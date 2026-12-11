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

//! Default concurrency, refresh, and retry settings for dependency resolution.

use std::time::Duration;

pub(super) const DEFAULT_MAX_CONCURRENT_RECONCILES: u16 = 100;
pub(super) const REFRESH_INTERVAL: Duration = Duration::from_secs(300);
pub(super) const RETRY_INTERVAL: Duration = Duration::from_secs(30);
pub(super) const CONFLICT_RETRY_INTERVAL: Duration = Duration::from_secs(1);
