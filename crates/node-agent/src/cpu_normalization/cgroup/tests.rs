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

// Exercise the same filesystem operations as the agent without a host mount.
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::cpu_normalization::protocol::{LinuxContainer, LinuxCpu, LinuxPod, LinuxResources};

struct Fixture {
    root: PathBuf,
    pod: PodSandbox,
    container: Container,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().join(format!(
            "kaptain-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        let pod = PodSandbox {
            id: "sandbox".into(),
            uid: "abcd-1234".into(),
            namespace: "default".into(),
            linux: Some(LinuxPod {
                cgroup_parent:
                    "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podabcd_1234.slice"
                        .into(),
            }),
        };
        let container = Container {
            id: "a".repeat(64),
            pod_sandbox_id: "sandbox".into(),
            linux: Some(LinuxContainer {
                resources: Some(LinuxResources {
                    cpu: Some(LinuxCpu {
                        quota: Some(100_000),
                        period: Some(100_000),
                    }),
                }),
            }),
            ..Default::default()
        };
        Self {
            root,
            pod,
            container,
        }
    }

    fn plan(&self, ratio: &str) -> Option<Quota> {
        Quota::new(
            &self.root,
            &self.pod,
            &self.container,
            &ratio.parse().unwrap(),
        )
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}

#[test]
fn only_scales_matching_finite_quotas_and_rechecks_the_parent() {
    let f = Fixture::new();
    for (ratio, target) in [("0.5", "200000 100000"), ("1.5", "66666 100000")] {
        let quota = f.plan(ratio).unwrap();
        fs::create_dir_all(&quota.leaf).unwrap();
        let leaf = quota.leaf.join(CPU_MAX);
        let parent = quota.leaf.parent().unwrap().join(CPU_MAX);
        fs::write(&leaf, "100000 100000\n").unwrap();
        for other in ["max 100000", "150000 100000", "100000 50000"] {
            fs::write(&parent, other).unwrap();
            quota.apply().unwrap();
            assert_eq!(fs::read_to_string(&leaf).unwrap().trim(), target);
            assert_eq!(fs::read_to_string(&parent).unwrap(), other);
        }
        fs::write(&parent, "100000 100000").unwrap();
        quota.apply().unwrap();
        quota.apply().unwrap();
        assert_eq!(fs::read_to_string(&parent).unwrap().trim(), target);
        assert_eq!(fs::read_to_string(&leaf).unwrap().trim(), target);
        for other in ["max 100000", "20000 100000", "100000 50000"] {
            fs::write(&leaf, other).unwrap();
            fs::write(&parent, "100000 100000").unwrap();
            quota.apply().unwrap();
            assert_eq!(fs::read_to_string(&leaf).unwrap(), other);
            assert_eq!(fs::read_to_string(&parent).unwrap(), "100000 100000");
        }
    }
}

#[test]
fn requires_a_matching_sandbox_pod_and_container_under_the_mounted_slice() {
    let mut f = Fixture::new();
    assert!(f.plan("1").is_none());
    assert!(f.plan("0.8").is_some());
    f.pod.linux.as_mut().unwrap().cgroup_parent =
        "/kubelet.slice/kubelet-kubepods.slice/kubelet-kubepods-podabcd_1234.slice".into();
    assert_eq!(
        f.plan("0.8").unwrap().leaf,
        f.root
            .join("kubelet-kubepods-podabcd_1234.slice")
            .join(format!("cri-containerd-{}.scope", f.container.id))
    );
    f.pod.id = "different".into();
    assert!(f.plan("0.8").is_none());
    f.pod.id = "sandbox".into();
    f.pod.uid = "0000".into();
    assert!(f.plan("0.8").is_none());
    f.pod.uid = "abcd-1234".into();
    f.container.id = "../".repeat(21) + "a";
    assert!(f.plan("0.8").is_none());
}

#[test]
fn no_work_for_missing_or_unlimited_quota_or_missing_period() {
    let mut f = Fixture::new();
    for (quota, period) in [
        (None, Some(100000)),
        (Some(-1), Some(100000)),
        (Some(0), Some(100000)),
        (Some(100000), None),
    ] {
        f.container
            .linux
            .as_mut()
            .unwrap()
            .resources
            .as_mut()
            .unwrap()
            .cpu = Some(LinuxCpu { quota, period });
        assert!(f.plan("0.5").is_none());
    }
    assert!(check_mount(&f.root).is_err());
}

#[test]
fn a_second_workload_scope_protects_the_shared_pod_budget() {
    let f = Fixture::new();
    let quota = f.plan("0.5").unwrap();
    fs::create_dir_all(&quota.leaf).unwrap();
    let pod = quota.leaf.parent().unwrap();
    fs::create_dir(pod.join("cri-containerd-sidecar.scope")).unwrap();
    let leaf = quota.leaf.join(CPU_MAX);
    let parent = pod.join(CPU_MAX);
    fs::write(&leaf, "100000 100000").unwrap();
    fs::write(&parent, "100000 100000").unwrap();
    quota.apply().unwrap();
    assert_eq!(fs::read_to_string(leaf).unwrap(), "200000 100000");
    assert_eq!(fs::read_to_string(parent).unwrap(), "100000 100000");
}
