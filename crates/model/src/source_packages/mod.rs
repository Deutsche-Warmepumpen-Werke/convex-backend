use std::{
    collections::HashSet,
    sync::Arc,
};

use anyhow::Context;
use common::{
    components::ComponentId,
    document::ParsedDocument,
    query::Order,
    runtime::Runtime,
    types::ModuleEnvironment,
};
use database::{
    SystemMetadataModel,
    Transaction,
};
use value::{
    id_v6::DeveloperDocumentId,
    TableName,
    TableNamespace,
};

use crate::{
    modules::ModuleModel,
    source_packages::types::{
        PushSourcePackages,
        SourcePackage,
        SourcePackageId,
    },
    SystemIndex,
    SystemTable,
};

pub mod native;
pub mod runtime_content;
pub mod types;
pub mod upload_download;

pub const SOURCE_PACKAGES_TABLE: TableName = TableName::const_new("_source_packages");

pub struct SourcePackagesTable;
impl SystemTable for SourcePackagesTable {
    type Metadata = SourcePackage;

    const TABLE_NAME: TableName = SOURCE_PACKAGES_TABLE;

    fn indexes() -> Vec<SystemIndex<Self>> {
        vec![]
    }
}

pub struct SourcePackageModel<'a, RT: Runtime> {
    tx: &'a mut Transaction<RT>,
    namespace: TableNamespace,
}

impl<'a, RT: Runtime> SourcePackageModel<'a, RT> {
    pub fn new(tx: &'a mut Transaction<RT>, namespace: TableNamespace) -> Self {
        Self { tx, namespace }
    }

    #[fastrace::trace]
    pub async fn put(&mut self, source_package: SourcePackage) -> anyhow::Result<SourcePackageId> {
        anyhow::ensure!(
            self.namespace == TableNamespace::Global || source_package.native_resident.is_none(),
            "Native resident selection belongs to the root source package"
        );
        // Latest-record reads are activation authority, including for empty
        // packages. Serialize inserts and advance past the previous record:
        // transaction start times can tie or differ from commit order.
        if let Some(previous) = self.get_latest_record().await? {
            self.tx.advance_creation_time(previous.creation_time())?;
        }
        let document_id = SystemMetadataModel::new(self.tx, self.namespace)
            .insert(&SOURCE_PACKAGES_TABLE, source_package.try_into()?)
            .await?;
        let id: DeveloperDocumentId = document_id.into();
        Ok(id.into())
    }

    pub async fn put_all(
        &mut self,
        source_packages: PushSourcePackages,
    ) -> anyhow::Result<PushSourcePackages<SourcePackageId>> {
        Ok(match source_packages {
            PushSourcePackages::Combined(package) => {
                PushSourcePackages::Combined(self.put(package).await?)
            },
            PushSourcePackages::Split { isolate, node } => PushSourcePackages::Split {
                isolate: self.put(isolate).await?,
                node: match node {
                    Some(package) => Some(self.put(package).await?),
                    None => None,
                },
            },
        })
    }

    pub async fn get(
        &mut self,
        source_package_id: SourcePackageId,
    ) -> anyhow::Result<Arc<ParsedDocument<SourcePackage>>> {
        self.tx
            .get_system::<SourcePackagesTable>(
                self.namespace,
                DeveloperDocumentId::from(source_package_id),
            )
            .await?
            .context("Couldn't find source package")
    }

    pub async fn get_latest(
        &mut self,
        environment: ModuleEnvironment,
    ) -> anyhow::Result<Option<Arc<ParsedDocument<SourcePackage>>>> {
        let mut latest_source_pkg: Option<Arc<ParsedDocument<SourcePackage>>> = None;

        // TODO(lee) pass component down, instead of deriving it from the tablet.
        let component = match self.namespace {
            TableNamespace::Global => ComponentId::Root,
            TableNamespace::ByComponent(id) => ComponentId::Child(id),
        };

        let mut seen = HashSet::new();
        for module in ModuleModel::new(self.tx)
            .get_all_metadata(component)
            .await?
        {
            if !seen.insert(module.source_package_id) {
                // Small CPU optimization to avoid going through the transaction fetch machinery
                continue;
            }
            let src_package = self.get(module.source_package_id).await?;
            if !src_package.environment.contains(environment) {
                continue;
            }
            if let Some(latest) = &latest_source_pkg {
                if src_package.creation_time() > latest.creation_time() {
                    latest_source_pkg = Some(src_package);
                }
            } else {
                latest_source_pkg = Some(src_package);
            }
        }

        Ok(latest_source_pkg)
    }

    /// Combined deployments can retain older module references even when
    /// cutover activated a new archive. A split deployment from another
    /// server has no single activation record and must select by environment.
    pub async fn get_node_execution_package(
        &mut self,
    ) -> anyhow::Result<Option<Arc<ParsedDocument<SourcePackage>>>> {
        let latest = self.get_latest_record().await?;
        if latest
            .as_ref()
            .is_some_and(|package| package.environment != types::SourcePackageEnvironment::Combined)
        {
            return self.get_latest(ModuleEnvironment::Node).await;
        }
        Ok(latest)
    }

    /// Select activation authority at the caller's snapshot without making the
    /// activation record a behavioral dependency. Execution must separately
    /// track all code/configuration it can observe. Explicit
    /// deployment-metadata reads must continue to use `get_latest_record`.
    pub async fn get_latest_for_runtime_selection(
        &mut self,
    ) -> anyhow::Result<Option<Arc<ParsedDocument<SourcePackage>>>> {
        let component = match self.namespace {
            TableNamespace::Global => ComponentId::Root,
            TableNamespace::ByComponent(id) => ComponentId::Child(id),
        };
        let pending_package = self
            .tx
            .table_mapping()
            .namespace(self.namespace)
            .id_if_exists(&SOURCE_PACKAGES_TABLE)
            .is_some_and(|tablet| self.tx.has_pending_write(tablet));
        if pending_package || ModuleModel::new(self.tx).has_pending_module(component) {
            // A snapshot clone discards pending writes, including standalone
            // module changes. Keep the transactional read in this exceptional case.
            return self.get_latest_record().await;
        }
        let mut snapshot = self.tx.clone_for_snapshot_query();
        SourcePackageModel::new(&mut snapshot, self.namespace)
            .get_latest_record()
            .await
    }

    /// Returns the newest package record visible to this transaction, including
    /// an empty package that no module metadata references.
    pub async fn get_latest_record(
        &mut self,
    ) -> anyhow::Result<Option<Arc<ParsedDocument<SourcePackage>>>> {
        let index = SystemIndex::<SourcePackagesTable>::by_creation_time();
        let mut query = self
            .tx
            .query_system(self.namespace, &index)?
            .order(Order::Desc)
            .build();
        query.next().await
    }
}
