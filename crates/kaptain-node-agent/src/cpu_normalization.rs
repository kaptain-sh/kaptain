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

//! Normalize container CPU limits using the ratio published on the Node.

#[cfg(unix)]
mod protocol;
mod quota;
#[cfg(unix)]
mod runtime;
#[cfg(unix)]
mod snapshot;

pub use quota::quota_update_us;
#[cfg(unix)]
pub use runtime::run;
#[cfg(unix)]
pub use snapshot::plan_existing_quotas;
