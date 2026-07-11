/* -------------------------------------------------------------------------- *\
 *                |   █████╗ ██╗   ██╗██████╗  █████╗ ███████╗ |              *
 *                |  ██╔══██╗██║   ██║██╔══██╗██╔══██╗██╔════╝ |              *
 *                |  ███████║██║   ██║██████╔╝███████║█████╗   |              *
 *                |  ██╔══██║██║   ██║██╔══██╗██╔══██║██╔══╝   |              *
 *                |  ██║  ██║╚██████╔╝██║  ██║██║  ██║███████╗ |              *
 *                |  ╚═╝  ╚═╝ ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝ |              *
 *                +--------------------------------------------+              *
 *                                                                            *
 *                         Distributed Systems Runtime                        *
 * -------------------------------------------------------------------------- *
 * Copyright 2022 - 2024, the aurae contributors                              *
 * SPDX-License-Identifier: Apache-2.0                                        *
\* -------------------------------------------------------------------------- */

use super::error::{Result, RuntimeServiceError};
use crate::cri::container::TenantContainer;
use crate::cri::sandbox::Sandbox;
use std::collections::HashMap;

/// Cache is the in-memory cache which is embedded
/// into the SandboxCache structure which provides access
/// and controls for the cache.
type Cache = HashMap<String, Sandbox>;

#[derive(Debug, Clone, Default)]
pub struct SandboxCache {
    cache: Cache,
}

impl SandboxCache {
    pub fn add(&mut self, sandbox_id: String, sandbox: Sandbox) -> Result<()> {
        if self.cache.contains_key(&sandbox_id) {
            return Err(RuntimeServiceError::SandboxExists { sandbox_id });
        }
        let _ = self.cache.insert(sandbox_id, sandbox);
        Ok(())
    }

    pub fn get_mut(&mut self, sandbox_id: &String) -> Result<&mut Sandbox> {
        let Some(sandbox) = self.cache.get_mut(sandbox_id) else {
            return Err(RuntimeServiceError::SandboxNotFound {
                sandbox_id: sandbox_id.clone(),
            });
        };
        Ok(sandbox)
    }

    pub fn list_mut(&mut self) -> Vec<&mut Sandbox> {
        self.cache.values_mut().collect()
    }

    pub fn list(&self) -> Vec<&Sandbox> {
        self.cache.values().collect()
    }

    pub fn remove(&mut self, sandbox_id: &String) -> Result<()> {
        if self.cache.remove(sandbox_id).is_none() {
            return Err(RuntimeServiceError::SandboxNotFound {
                sandbox_id: sandbox_id.clone(),
            });
        }
        Ok(())
    }

    /// Find a tenant container by id across all sandboxes. Container ids
    /// are generated uuids, so at most one sandbox holds a match.
    pub fn get_tenant_mut(
        &mut self,
        container_id: &str,
    ) -> Result<&mut TenantContainer> {
        self.cache
            .values_mut()
            .flat_map(|sandbox| sandbox.tenants.iter_mut())
            .find(|tenant| tenant.id() == container_id)
            .ok_or_else(|| RuntimeServiceError::ContainerNotFound {
                container_id: container_id.to_string(),
            })
    }

    /// All tenant containers across all sandboxes.
    pub fn list_tenants_mut(&mut self) -> Vec<&mut TenantContainer> {
        self.cache
            .values_mut()
            .flat_map(|sandbox| sandbox.tenants.iter_mut())
            .collect()
    }
}
