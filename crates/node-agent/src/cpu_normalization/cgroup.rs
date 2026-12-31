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

//! CPU bandwidth on a writable cgroup v2 kubepods slice (systemd + containerd).

use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use kaptain_api::cpu::CpuRatio;

use super::protocol::{Container, PodSandbox};
use super::quota_update_us;

pub(super) const ROOT: &str = "/host-kubepods";
const CPU_MAX: &str = "cpu.max";

pub(super) fn check_mount(root: &Path) -> io::Result<()> {
    fs::metadata(root.join("cgroup.controllers"))?;
    OpenOptions::new().write(true).open(root.join(CPU_MAX))?;
    Ok(())
}

pub(super) struct Quota {
    pub leaf: PathBuf,
    sandbox: OsString,
    declared: String,
    target: String,
}

impl Quota {
    pub fn new(
        root: &Path,
        pod: &PodSandbox,
        container: &Container,
        ratio: &CpuRatio,
    ) -> Option<Self> {
        let cpu = container.linux.as_ref()?.resources.as_ref()?.cpu.as_ref()?;
        let (quota, period) = (cpu.quota?, cpu.period?);
        let target = match quota_update_us(ratio, quota, quota) {
            Ok(value) => value?,
            Err(error) => {
                tracing::warn!(error, container = %container.id, "Invalid CPU quota");
                return None;
            }
        };
        let leaf = container_path(root, pod, container)?;
        Some(Self {
            leaf,
            sandbox: format!("cri-containerd-{}.scope", pod.id).into(),
            declared: format!("{quota} {period}"),
            target: format!("{target} {period}"),
        })
    }

    pub fn apply(&self) -> io::Result<()> {
        let pod = self.leaf.parent().expect("container has a pod slice");
        let leaf = self.leaf.join(CPU_MAX);
        let observed = fs::read_to_string(&leaf)?;
        if observed.trim() == self.declared {
            self.write(&leaf)?;
        } else if observed.trim() != self.target {
            return Ok(());
        }

        // Never derive a shared Pod budget from one of its containers.
        let parent = pod.join(CPU_MAX);
        if fs::read_to_string(&parent)?.trim() != self.declared {
            return Ok(());
        }
        for entry in fs::read_dir(pod)? {
            let entry = entry?;
            if entry.file_type()?.is_dir()
                && entry.file_name() != self.sandbox
                && entry.path() != self.leaf
            {
                return Ok(());
            }
        }
        self.write(&parent)
    }

    fn write(&self, file: &Path) -> io::Result<()> {
        let mut output = OpenOptions::new().write(true).truncate(true).open(file)?;
        // Each write to cpu.max is a command, including a separate newline.
        output.write_all(self.target.as_bytes())
    }
}

fn container_path(root: &Path, pod: &PodSandbox, container: &Container) -> Option<PathBuf> {
    if pod.namespace.is_empty()
        || pod.id.is_empty()
        || pod.id != container.pod_sandbox_id
        || pod.uid.is_empty()
        || !pod.uid.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
        || container.id.len() != 64
        || !container.id.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    // Generate the expected path from IDs. Never join an arbitrary runtime
    // path onto the writable mount. The prefix depends on the kubelet root.
    let uid = pod.uid.replace('-', "_");
    let parent = &pod.linux.as_ref()?.cgroup_parent;
    let (prefix, relative) = if let Some(path) = parent.strip_prefix("/kubepods.slice/") {
        ("kubepods", path)
    } else {
        (
            "kubelet-kubepods",
            parent.strip_prefix("/kubelet.slice/kubelet-kubepods.slice/")?,
        )
    };
    let valid = relative == format!("{prefix}-pod{uid}.slice")
        || relative == format!("{prefix}-burstable.slice/{prefix}-burstable-pod{uid}.slice");
    valid.then(|| {
        root.join(relative)
            .join(format!("cri-containerd-{}.scope", container.id))
    })
}

#[cfg(test)]
mod tests;
