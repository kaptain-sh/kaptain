// Copyright 2026 The Kaptain Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io::ErrorKind;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::transport::{Register, Request, Response};
use super::*;

fn call(id: u32, method: &str, payload: &[u8]) -> Vec<u8> {
    let request = Request {
        service: "nri.pkg.api.v1alpha1.Plugin".into(),
        method: method.into(),
        payload: payload.to_vec().into(),
    }
    .encode_to_vec();
    let mut frame = (request.len() as u32).to_be_bytes().to_vec();
    frame.extend(id.to_be_bytes());
    frame.extend([1, 0]);
    frame.extend(request);
    frame
}

async fn fragment(peer: &mut UnixStream, channel: u32, data: &[u8]) {
    peer.write_u32(channel).await.unwrap();
    peer.write_u32(data.len() as u32).await.unwrap();
    peer.write_all(data).await.unwrap();
}

async fn read_rpc(peer: &mut UnixStream, channel: u32, id: u32, kind: u8) -> Vec<u8> {
    assert_eq!(peer.read_u32().await.unwrap(), channel);
    let size = peer.read_u32().await.unwrap();
    assert_eq!(peer.read_u32().await.unwrap(), size - 10);
    assert_eq!(peer.read_u32().await.unwrap(), id);
    assert_eq!(peer.read_u8().await.unwrap(), kind);
    assert_eq!(peer.read_u8().await.unwrap(), 0);
    let mut payload = vec![0; size as usize - 10];
    peer.read_exact(&mut payload).await.unwrap();
    payload
}

#[tokio::test]
async fn mux_reassembles_interleaved_frames_and_rejects_oversize_before_allocation() {
    let (socket, mut peer) = UnixStream::pair().unwrap();
    let mut conn = Connection::register(socket).await.unwrap();
    let registration = read_rpc(&mut peer, 2, 1, 1).await;
    let rpc = Request::decode(&*registration).unwrap();
    assert_eq!(rpc.method, "RegisterPlugin");
    assert_eq!(Register::decode(&*rpc.payload).unwrap().name, "kaptain-cpu");
    let frame = call(7, METHOD_CONFIGURE, &[]);
    fragment(&mut peer, 1, &frame[..6]).await;
    fragment(&mut peer, 2, &[0, 0, 0, 0, 0, 0, 0, 1, 2, 0]).await;
    fragment(&mut peer, 1, &frame[6..]).await;
    assert!(matches!(conn.next().await.unwrap(), Incoming::Registered));
    let Incoming::Call(id, request) = conn.next().await.unwrap() else {
        panic!("missing Configure call");
    };
    assert_eq!(request.method, "Configure");
    conn.reply(id, Err("invalid request")).await.unwrap();
    let bytes = read_rpc(&mut peer, 1, 7, 2).await;
    assert_eq!(Response::decode(&*bytes).unwrap().status.unwrap().code, 3);
    peer.write_u32(1).await.unwrap();
    peer.write_u32(u32::MAX).await.unwrap();
    assert_eq!(
        conn.next().await.err().unwrap().kind(),
        ErrorKind::InvalidData
    );
}

#[tokio::test(start_paused = true)]
async fn early_configure_needs_registration_confirmation_before_the_deadline() {
    for confirm in [true, false] {
        let (socket, mut peer) = UnixStream::pair().unwrap();
        let runtime = async {
            read_rpc(&mut peer, 2, 1, 1).await;
            fragment(&mut peer, 1, &call(1, METHOD_CONFIGURE, &[])).await;
            let response = read_rpc(&mut peer, 1, 1, 2).await;
            let reply = Response::decode(&*response).unwrap();
            assert_eq!(reply.payload, [16, 136, 1]);
            if confirm {
                fragment(&mut peer, 2, &[0, 0, 0, 0, 0, 0, 0, 1, 2, 0]).await;
            } else {
                tokio::time::advance(HANDSHAKE).await;
            }
        };
        let (outcome, ()) = tokio::join!(subscribe(socket, EVENTS), runtime);
        if confirm {
            outcome.unwrap();
        } else {
            assert_eq!(outcome.err().unwrap().kind(), ErrorKind::TimedOut);
        }
    }
}

#[tokio::test]
async fn session_routes_only_container_events_and_replies_on_the_callers_stream() {
    let (socket, mut peer) = UnixStream::pair().unwrap();
    let agent = serve(socket, |event, payload| {
        assert_eq!(payload, b"opaque");
        Ok(match event {
            ContainerEvent::Create => b"adjust".to_vec(),
            ContainerEvent::Update => b"update".to_vec(),
        })
    });
    let runtime = async {
        read_rpc(&mut peer, 2, 1, 1).await;
        fragment(&mut peer, 2, &[0, 0, 0, 0, 0, 0, 0, 1, 2, 0]).await;
        // Keep the peer's wire names independent of the dispatch constants.
        for (id, method, data, expected) in [
            (1, "Configure", &[][..], &[16, 136, 1][..]),
            (3, "Synchronize", &[24, 1], &[16, 1]),
            (5, "Synchronize", &[], &[]),
            (7, "CreateContainer", b"opaque", b"adjust"),
            (9, "UpdateContainer", b"opaque", b"update"),
            (11, "Shutdown", &[], &[]),
        ] {
            fragment(&mut peer, 1, &call(id, method, data)).await;
            let response = read_rpc(&mut peer, 1, id, 2).await;
            let reply = Response::decode(&*response).unwrap();
            assert!(reply.status.is_none());
            assert_eq!(reply.payload, expected);
        }
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(agent, runtime).0.unwrap()
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn readiness_waits_for_the_final_sync_reply_and_never_blocks_events() {
    for finish in [false, true] {
        let (socket, mut peer) = UnixStream::pair().unwrap();
        let ready = std::cell::Cell::new(false);
        let chunks = std::cell::RefCell::new(Vec::new());
        let agent = observe(
            socket,
            |_, more| {
                chunks.borrow_mut().push(more);
                Ok(())
            },
            |data| {
                assert_eq!(data, b"notification");
                Ok(())
            },
            |stopped| async {
                ready.set(true);
                stopped.await.unwrap();
            },
        );
        let runtime = async {
            read_rpc(&mut peer, 2, 1, 1).await;
            fragment(&mut peer, 2, &[0, 0, 0, 0, 0, 0, 0, 1, 2, 0]).await;
            fragment(&mut peer, 1, &call(1, "Configure", &[])).await;
            let reply = read_rpc(&mut peer, 1, 1, 2).await;
            assert_eq!(Response::decode(&*reply).unwrap().payload, [16, 192, 2]);
            assert!(!ready.get());
            fragment(&mut peer, 1, &call(3, "Synchronize", &[24, 1])).await;
            read_rpc(&mut peer, 1, 3, 2).await;
            assert!(!ready.get());
            if !finish {
                tokio::time::advance(HANDSHAKE).await;
                return;
            }
            fragment(&mut peer, 1, &call(5, "Synchronize", &[])).await;
            read_rpc(&mut peer, 1, 5, 2).await;
            assert!(ready.get());
            assert_eq!(*chunks.borrow(), [true, false]);
            fragment(&mut peer, 1, &call(7, "StateChange", b"notification")).await;
            let response = read_rpc(&mut peer, 1, 7, 2).await;
            let reply = Response::decode(&*response).unwrap();
            assert!(reply.status.is_none() && reply.payload.is_empty());
            fragment(&mut peer, 1, &call(9, "Shutdown", &[])).await;
            read_rpc(&mut peer, 1, 9, 2).await;
        };
        let (result, ()) = tokio::join!(agent, runtime);
        if finish {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
            assert!(!ready.get());
        }
    }
}
