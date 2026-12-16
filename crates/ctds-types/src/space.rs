//! Deterministic spatial hierarchy (`Community -> Building -> Room`) and `Source -> Room` bindings.
//!
//! Unifies the frozen WP `001–007` multi-space tree contract (`ctds_env_syn.py`) with the C01
//! single-room runtime profile (`[AMBIGUITY-01] = A`) using deterministic `BTreeMap` collections.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::error::TypesError;
use crate::ids::{BindingRevision, BuildingId, CommunityId, RoomId, SourceId};
use crate::primitives::SafeLabelZh;

/// Community node at the root of a CTDS spatial domain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommunityNode {
    /// Unique community identifier.
    pub community_id: CommunityId,
    /// Human-readable Chinese label.
    pub label_zh: SafeLabelZh,
}

/// Building node belonging to a specific parent [`CommunityId`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildingNode {
    /// Unique building identifier.
    pub building_id: BuildingId,
    /// Parent community identifier (must exist in [`SpaceTree`]).
    pub community_id: CommunityId,
    /// Human-readable Chinese label.
    pub label_zh: SafeLabelZh,
}

/// Monitored room node belonging to a specific parent [`BuildingId`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomNode {
    /// Unique room identifier.
    pub room_id: RoomId,
    /// Parent building identifier (must exist in [`SpaceTree`]).
    pub building_id: BuildingId,
    /// Human-readable Chinese label (e.g. `"睡眠房"`).
    pub label_zh: SafeLabelZh,
}

/// Versioned binding associating a physical/synthetic [`SourceId`] with exactly one [`RoomId`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRoomBinding {
    /// Registered source identifier.
    pub source_id: SourceId,
    /// Bound destination room identifier.
    pub room_id: RoomId,
    /// Monotonically non-decreasing revision number.
    pub revision: BindingRevision,
}

/// Referentially-Checked Spatial Hierarchy (`Community -> Building -> Room <- Source`).
///
/// ## Referential Integrity Invariants
/// - Every registered `BuildingNode` references an existing `CommunityId`.
/// - Every registered `RoomNode` references an existing `BuildingId`.
/// - Every `SourceRoomBinding` references an existing `RoomId`, and rebinding an existing
///   `SourceId` to a different `RoomId` requires a strictly greater `BindingRevision`.
/// - Internal maps use `BTreeMap` so iteration and serialization order is 100% deterministic.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize)]
pub struct SpaceTree {
    communities: BTreeMap<CommunityId, CommunityNode>,
    buildings: BTreeMap<BuildingId, BuildingNode>,
    rooms: BTreeMap<RoomId, RoomNode>,
    bindings: BTreeMap<SourceId, SourceRoomBinding>,
}

impl SpaceTree {
    /// Creates an empty `SpaceTree`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Constructs the canonical C01 single-room spatial tree (`ctds-community-01` -> `ctds-building-01` -> `room_id`).
    ///
    /// # Errors
    /// Returns [`TypesError`] only if default static identifiers fail validation (unreachable for valid constants).
    pub fn single_room_default(
        room_id: RoomId,
        room_label_zh: SafeLabelZh,
    ) -> Result<Self, TypesError> {
        let mut tree = Self::new();
        let community_id = CommunityId::try_new("ctds-community-01")?;
        let building_id = BuildingId::try_new("ctds-building-01")?;
        tree.register_community(CommunityNode {
            community_id: community_id.clone(),
            label_zh: SafeLabelZh::try_new("本地共同体")?,
        });
        tree.register_building(BuildingNode {
            building_id: building_id.clone(),
            community_id,
            label_zh: SafeLabelZh::try_new("默认楼栋")?,
        })?;
        tree.register_room(RoomNode {
            room_id,
            building_id,
            label_zh: room_label_zh,
        })?;
        Ok(tree)
    }

    /// Inserts or updates a community root node.
    pub fn register_community(&mut self, node: CommunityNode) {
        self.communities.insert(node.community_id.clone(), node);
    }

    /// Registers a building under an existing community.
    ///
    /// # Errors
    /// Returns [`TypesError::SpaceHierarchyConflict`] if `node.community_id` is not registered.
    pub fn register_building(&mut self, node: BuildingNode) -> Result<(), TypesError> {
        if !self.communities.contains_key(&node.community_id) {
            return Err(TypesError::SpaceHierarchyConflict {
                reason: format!("parent community `{}` is not registered", node.community_id),
            });
        }
        self.buildings.insert(node.building_id.clone(), node);
        Ok(())
    }

    /// Registers a room under an existing building.
    ///
    /// # Errors
    /// Returns [`TypesError::SpaceHierarchyConflict`] if `node.building_id` is not registered.
    pub fn register_room(&mut self, node: RoomNode) -> Result<(), TypesError> {
        if !self.buildings.contains_key(&node.building_id) {
            return Err(TypesError::SpaceHierarchyConflict {
                reason: format!("parent building `{}` is not registered", node.building_id),
            });
        }
        self.rooms.insert(node.room_id.clone(), node);
        Ok(())
    }

    /// Binds a `SourceId` to an existing `RoomId` at `revision`.
    ///
    /// Re-registering the exact same `(source_id, room_id)` at `>= existing.revision` is idempotent;
    /// moving a `source_id` to a different `room_id` requires `revision > existing.revision`, and
    /// stale revisions (`revision < existing.revision`) are rejected.
    ///
    /// # Errors
    /// Returns [`TypesError::SpaceHierarchyConflict`] if `room_id` is unknown or `revision` violates monotonicity.
    pub fn bind_source(
        &mut self,
        source_id: SourceId,
        room_id: RoomId,
        revision: BindingRevision,
    ) -> Result<(), TypesError> {
        if !self.rooms.contains_key(&room_id) {
            return Err(TypesError::SpaceHierarchyConflict {
                reason: format!("target room `{room_id}` is not registered"),
            });
        }
        if let Some(existing) = self.bindings.get(&source_id) {
            if revision < existing.revision {
                return Err(TypesError::SpaceHierarchyConflict {
                    reason: format!(
                        "stale binding revision {} < existing {} for source `{source_id}`",
                        revision.get(),
                        existing.revision.get()
                    ),
                });
            }
            if existing.room_id != room_id && revision == existing.revision {
                return Err(TypesError::SpaceHierarchyConflict {
                    reason: format!(
                        "rebinding source `{source_id}` from `{}` to `{room_id}` requires incrementing binding_revision above {}",
                        existing.room_id,
                        existing.revision.get()
                    ),
                });
            }
        }
        self.bindings.insert(
            source_id.clone(),
            SourceRoomBinding {
                source_id,
                room_id,
                revision,
            },
        );
        Ok(())
    }

    /// Verifies that `source_id` is bound to `expected_room_id` (matching `validate_binding` in `ctds_env_syn.py`).
    ///
    /// # Errors
    /// Returns [`TypesError::SpaceHierarchyConflict`] if the source or room is unknown or bound elsewhere.
    pub fn verify_binding(
        &self,
        source_id: &SourceId,
        expected_room_id: &RoomId,
    ) -> Result<&SourceRoomBinding, TypesError> {
        if !self.rooms.contains_key(expected_room_id) {
            return Err(TypesError::SpaceHierarchyConflict {
                reason: format!("unknown room `{expected_room_id}`"),
            });
        }
        let Some(binding) = self.bindings.get(source_id) else {
            return Err(TypesError::SpaceHierarchyConflict {
                reason: format!("unbound source `{source_id}`"),
            });
        };
        if &binding.room_id != expected_room_id {
            return Err(TypesError::SpaceHierarchyConflict {
                reason: format!(
                    "source `{source_id}` is bound to `{}`, not `{expected_room_id}`",
                    binding.room_id
                ),
            });
        }
        Ok(binding)
    }

    /// Looks up a registered room by ID.
    #[must_use]
    pub fn room(&self, room_id: &RoomId) -> Option<&RoomNode> {
        self.rooms.get(room_id)
    }

    /// Resolves the full `(CommunityNode, BuildingNode, RoomNode)` lineage for `room_id`.
    #[must_use]
    pub fn resolve_lineage(
        &self,
        room_id: &RoomId,
    ) -> Option<(&CommunityNode, &BuildingNode, &RoomNode)> {
        let room = self.rooms.get(room_id)?;
        let building = self.buildings.get(&room.building_id)?;
        let community = self.communities.get(&building.community_id)?;
        Some((community, building, room))
    }

    /// Returns an ordered map reference of all registered rooms.
    #[must_use]
    pub const fn rooms(&self) -> &BTreeMap<RoomId, RoomNode> {
        &self.rooms
    }

    /// Returns an ordered map reference of all source-to-room bindings.
    #[must_use]
    pub const fn bindings(&self) -> &BTreeMap<SourceId, SourceRoomBinding> {
        &self.bindings
    }
}
