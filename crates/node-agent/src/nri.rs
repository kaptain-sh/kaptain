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

//! Container requests and lifecycle notifications on a containerd NRI v0.11 session.

mod transport;

#[cfg(test)]
mod tests;

use std::io;
use std::time::Duration;

use prost::Message;
use tokio::net::UnixStream;
use tokio::sync::oneshot;
use tokio::time::timeout;

use self::transport::{Connection, Incoming};

const HANDSHAKE: Duration = Duration::from_secs(10);
const PLUGIN_SERVICE: &str = "nri.pkg.api.v1alpha1.Plugin";
const METHOD_CONFIGURE: &str = "Configure";
const METHOD_SYNCHRONIZE: &str = "Synchronize";
const METHOD_CREATE_CONTAINER: &str = "CreateContainer";
const METHOD_UPDATE_CONTAINER: &str = "UpdateContainer";
const METHOD_STATE_CHANGE: &str = "StateChange";
const METHOD_SHUTDOWN: &str = "Shutdown";

// NRI sets bit (event number - 1) for CREATE_CONTAINER (4) and UPDATE_CONTAINER (8).
const EVENTS: i32 = (1 << 3) | (1 << 7);

// StateChange events carry the committed OCI resources, including after a resize.
pub(crate) const POST_START: i32 = 7;
pub(crate) const POST_UPDATE: i32 = 9;
const NOTIFICATIONS: i32 = (1 << (POST_START - 1)) | (1 << (POST_UPDATE - 1));

/// Container requests that can return an adjustment to the runtime.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContainerEvent {
    Create,
    Update,
}

/// Register on a connected socket and pass each container request to the handler.
/// Return an empty payload to leave the pending request unchanged.
///
/// # Errors
/// Returns an error on connection loss, invalid framing or a failed handshake.
pub async fn serve(
    socket: UnixStream,
    handle: impl Fn(ContainerEvent, &[u8]) -> Result<Vec<u8>, &'static str>,
) -> io::Result<()> {
    let mut conn = subscribe(socket, EVENTS).await?;
    timeout(HANDSHAKE, synchronize(&mut conn, |_, _| Ok(()))).await??;
    dispatch(conn, |method, payload| match method {
        METHOD_CREATE_CONTAINER => handle(ContainerEvent::Create, payload),
        METHOD_UPDATE_CONTAINER => handle(ContainerEvent::Update, payload),
        _ => Err("unexpected NRI method"),
    })
    .await
}

/// Observe snapshots and committed changes without returning resource adjustments.
pub(crate) async fn observe<F: Future<Output = ()>>(
    socket: UnixStream,
    snapshot: impl FnMut(&[u8], bool) -> io::Result<()>,
    mut changed: impl FnMut(&[u8]) -> Result<(), &'static str>,
    synchronized: impl FnOnce(oneshot::Receiver<()>) -> F,
) -> io::Result<()> {
    let mut conn = subscribe(socket, NOTIFICATIONS).await?;
    timeout(HANDSHAKE, synchronize(&mut conn, snapshot)).await??;
    let requests = dispatch(conn, move |method, payload| {
        if method != METHOD_STATE_CHANGE {
            return Err("unexpected NRI method");
        }
        changed(payload)?;
        Ok(Vec::new())
    });
    let (stop, stopped) = oneshot::channel();
    let task = synchronized(stopped);
    tokio::pin!(requests, task);
    tokio::select! {
        biased;
        result = &mut requests => {
            // Cancelling a PUT does not cancel its commit on the API server.
            // Let the reporter finish its outstanding write before withdrawal.
            let _ = stop.send(());
            task.await;
            result
        }
        () = &mut task => requests.await,
    }
}

async fn synchronize(
    conn: &mut Connection,
    mut snapshot: impl FnMut(&[u8], bool) -> io::Result<()>,
) -> io::Result<()> {
    loop {
        let Incoming::Call(id, req) = conn.next().await? else {
            return Err(io::Error::other("unexpected NRI registration response"));
        };
        if req.service != PLUGIN_SERVICE || req.method != METHOD_SYNCHRONIZE {
            return Err(io::Error::other("expected NRI synchronization"));
        }
        let sync = SynchronizeRequest::decode(req.payload.as_ref())?;
        snapshot(&req.payload, sync.more)?;
        let reply = SynchronizeResponse { more: sync.more };
        conn.reply(id, Ok(reply.encode_to_vec())).await?;
        if !sync.more {
            return Ok(());
        }
    }
}

async fn dispatch(
    mut conn: Connection,
    mut handle: impl FnMut(&str, &[u8]) -> Result<Vec<u8>, &'static str>,
) -> io::Result<()> {
    loop {
        let Incoming::Call(id, request) = conn.next().await? else {
            return Err(io::Error::other("duplicate NRI registration response"));
        };
        if request.service != PLUGIN_SERVICE {
            conn.reply(id, Err("unknown NRI service")).await?;
            continue;
        }
        if request.method == METHOD_SHUTDOWN {
            return conn.reply(id, Ok(Vec::new())).await;
        }
        let result = handle(&request.method, &request.payload);
        conn.reply(id, result).await?;
    }
}

async fn subscribe(socket: UnixStream, events: i32) -> io::Result<Connection> {
    timeout(HANDSHAKE, handshake(socket, events)).await?
}

async fn handshake(socket: UnixStream, events: i32) -> io::Result<Connection> {
    let mut conn = Connection::register(socket).await?;
    let mut registered = false;
    let mut configured = false;
    while !registered || !configured {
        match conn.next().await? {
            Incoming::Registered if !registered => registered = true,
            Incoming::Call(id, req)
                if !configured
                    && req.service == PLUGIN_SERVICE
                    && req.method == METHOD_CONFIGURE =>
            {
                conn.reply(id, Ok(ConfigureResponse { events }.encode_to_vec()))
                    .await?;
                configured = true;
            }
            _ => return Err(io::Error::other("unexpected NRI handshake message")),
        }
    }
    Ok(conn)
}

// Session fields from containerd/nri v0.11 pkg/api/api.proto.
#[derive(Message)]
struct ConfigureResponse {
    #[prost(int32, tag = "2")]
    events: i32,
}

#[derive(Message)]
struct SynchronizeRequest {
    #[prost(bool, tag = "3")]
    more: bool,
}

#[derive(Message)]
struct SynchronizeResponse {
    #[prost(bool, tag = "2")]
    more: bool,
}
