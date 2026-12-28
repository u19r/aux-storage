//! Wire-level DynamoDB entries: an AWS request in, its AWS response out. The
//! HTTP front door calls these; typed library entries build a request and call
//! them. Each one is the single place that adds admission and operation
//! metrics.
use futures::FutureExt as _;
use storage_types::{
    CreateTableRequest, CreateTableResponse, DeleteItemRequest, DeleteItemResponse, GetItemRequest,
    GetItemResponse, GetRecordsRequest, GetRecordsResponse, PutItemRequest, PutItemResponse,
    QueryRequest, QueryResponse, ReturnValuesOldNewUpdated, ScanRequest, ScanResponse,
    StorageResult, TableName, UpdateItemRequest, UpdateItemResponse, stream_arn_table_name,
    table_stamp::TableStamp,
};

#[cfg(feature = "fault-injection")]
use crate::database_manager::fault_plan::FaultPoint;
use crate::{
    admission::AdmissionClass,
    database_manager::{
        DatabaseManager, ROUTED_DEFAULT_CONNECTION_ID, record_storage_operation,
        table_stamp_check::{
            project_table_stamp, verify_partial_image, verify_read_items, verify_stamped_map,
        },
    },
    entity_envelope_apply::{
        PutEnvelope, UpdateEnvelope, UpdateTarget, apply_update_envelope, current_updated_at_ms,
        stamp_put,
    },
};

macro_rules! define_dynamo_manager_methods {
    (@method $remote:ident, $manager:ident, $request:ident, $response:ident, $metric:literal, Custom) => {};
    (@method $remote:ident, $manager:ident, $request:ident, $response:ident, $metric:literal, $admission:ident) => {
        pub async fn $manager(
            &self,
            request: storage_types::$request,
        ) -> StorageResult<storage_types::$response> {
            self.run_dynamo_admitted(
                ROUTED_DEFAULT_CONNECTION_ID,
                AdmissionClass::$admission,
                |dynamo| {
                    record_storage_operation($metric, async move { dynamo.$remote(request).await })
                },
            )
            .await
        }
    };
    ($(
        $action:ident: $target:literal,
        $remote:ident, $manager:ident, $request:ident, $response:ident,
        $decoder:ident, $metric:literal, $replay:ident, $admission:ident;
    )+) => {
        impl DatabaseManager {
            $(define_dynamo_manager_methods!(@method $remote, $manager, $request, $response, $metric, $admission);)+
        }
    };
}

storage_types::dynamo_operation_contract!(define_dynamo_manager_methods);

impl DatabaseManager {
    pub async fn create_table_request(
        &self,
        request: CreateTableRequest,
    ) -> StorageResult<CreateTableResponse> {
        self.run_dynamo_admitted(
            ROUTED_DEFAULT_CONNECTION_ID,
            AdmissionClass::Write,
            |dynamo| {
                record_storage_operation("create_table", async move {
                    dynamo.create_table_endpoint(request).await
                })
            },
        )
        .await
    }

    /// In single-table mode, stamps the table and `u_at` like
    /// `batch_write_item`, and checks the returned old image.
    pub async fn put_item_request(
        &self,
        mut request: PutItemRequest,
    ) -> StorageResult<PutItemResponse> {
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::Put) {
            Self::check_items(plan, FaultPoint::Put, std::iter::once(&request.item))?;
        }
        let table = self.stamped_table(&request.table_name);
        if let Some(table) = &table {
            stamp_put(
                &mut request.item,
                PutEnvelope {
                    table: Some(table),
                    updated_at_ms: Some(current_updated_at_ms()),
                },
            )?;
        }
        let response = self
            .run_dynamo_admitted(
                ROUTED_DEFAULT_CONNECTION_ID,
                AdmissionClass::Write,
                |dynamo| {
                    record_storage_operation("put_item", async move {
                        let bytes = request.item.payload_len() as u64;
                        let response = dynamo.put_item(request).await?;
                        storage_common::record_write_cost("put_item", "put", 1, bytes);
                        Ok(response)
                    })
                },
            )
            .await;
        self.verify_write_response(table.as_ref(), response, |response| {
            response.attributes.as_mut()
        })
    }

    pub fn get_item_request(
        &self,
        mut request: GetItemRequest,
    ) -> impl Future<Output = StorageResult<GetItemResponse>> {
        let table = self.stamped_table(&request.table_name);
        if table.is_some() {
            project_table_stamp(
                &mut request.projection_expression,
                request.attributes_to_get.as_mut(),
                request.expression_attribute_names.as_ref(),
            );
        }
        self.fetch_item(request).map(move |result| {
            let mut response = result?;
            if let Some(table) = &table {
                verify_read_items(table, response.item.iter_mut())?;
            }
            Ok(response)
        })
    }

    /// The admitted point read under every `GetItem` entry; the caller owns
    /// the table stamp decision.
    pub(super) fn fetch_item(
        &self,
        request: GetItemRequest,
    ) -> impl Future<Output = StorageResult<GetItemResponse>> {
        let read = self.run_dynamo_admitted(
            ROUTED_DEFAULT_CONNECTION_ID,
            AdmissionClass::PointRead,
            |dynamo| {
                record_storage_operation("get_item", async move {
                    let response = dynamo.get_item(request).await?;
                    super::item_cost::returned_items("get_item", "get", response.item.as_slice());
                    Ok(response)
                })
            },
        );
        #[cfg(feature = "fault-injection")]
        let read = read.map(move |result| {
            let response = result?;
            if let Some(plan) = self.watching_fault_plan(FaultPoint::Get) {
                Self::check_items(plan, FaultPoint::Get, response.item.iter())?;
            }
            Ok(response)
        });
        read
    }

    pub async fn delete_item_request(
        &self,
        request: DeleteItemRequest,
    ) -> StorageResult<DeleteItemResponse> {
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::Delete) {
            self.check_keyed_write(plan, FaultPoint::Delete, &request.table_name, &request.key)
                .await?;
        }
        let table = self.stamped_table(&request.table_name);
        let response = self
            .run_dynamo_admitted(
                ROUTED_DEFAULT_CONNECTION_ID,
                AdmissionClass::Write,
                |dynamo| {
                    record_storage_operation("delete_item", async move {
                        let bytes = storage_common::attr_map_payload_bytes(&request.key);
                        let response = dynamo.delete_item(request).await?;
                        storage_common::record_write_cost("delete_item", "delete", 1, bytes);
                        Ok(response)
                    })
                },
            )
            .await;
        self.verify_write_response(table.as_ref(), response, |response| {
            response.attributes.as_mut()
        })
    }

    /// The wire entry: in single-table mode, adds `u_at` and the table stamp
    /// (see `entity_envelope_apply`), and checks the returned image.
    pub async fn update_item_request(
        &self,
        request: UpdateItemRequest,
    ) -> StorageResult<UpdateItemResponse> {
        self.run_update_item(request, false).await
    }

    pub(super) async fn run_update_item(
        &self,
        mut request: UpdateItemRequest,
        format_version: bool,
    ) -> StorageResult<UpdateItemResponse> {
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::Update) {
            self.check_keyed_write(plan, FaultPoint::Update, &request.table_name, &request.key)
                .await?;
        }
        let table = self.stamped_table(&request.table_name);
        // A present blank expression takes no envelope, so validation rejects
        // it.
        let is_blank = request
            .update_expression
            .as_deref()
            .is_some_and(|expression| expression.trim().is_empty());
        if request.attribute_updates.is_none() && !is_blank {
            let had_expression = request.update_expression.is_some();
            let mut expression = request.update_expression.take().unwrap_or_default();
            apply_update_envelope(
                UpdateTarget {
                    table: &request.table_name,
                    key: &request.key,
                    expression: &mut expression,
                    names: &mut request.expression_attribute_names,
                    values: &mut request.expression_attribute_values,
                },
                UpdateEnvelope {
                    format_version,
                    table_stamp: table.is_some(),
                    updated_at_ms: table.is_some().then(current_updated_at_ms),
                },
            )?;
            request.update_expression =
                (had_expression || !expression.trim().is_empty()).then_some(expression);
        }
        let partial_image = matches!(
            request.return_values,
            Some(ReturnValuesOldNewUpdated::UpdatedOld | ReturnValuesOldNewUpdated::UpdatedNew)
        );
        let response = self
            .run_dynamo_admitted(
                ROUTED_DEFAULT_CONNECTION_ID,
                AdmissionClass::Write,
                |dynamo| {
                    record_storage_operation("update_item", async move {
                        let bytes = storage_common::serializable_payload_bytes(&request);
                        let response = dynamo.update_item(request).await?;
                        storage_common::record_write_cost("update_item", "update", 1, bytes);
                        Ok(response)
                    })
                },
            )
            .await;
        let mut response = self.verify_write_response(table.as_ref(), response, |response| {
            response.attributes.as_mut().filter(|_| !partial_image)
        })?;
        if let Some(table) = table.as_ref().filter(|_| partial_image) {
            verify_partial_image(table, &mut response.attributes)?;
        }
        Ok(response)
    }

    pub async fn query(&self, mut request: QueryRequest) -> StorageResult<QueryResponse> {
        let table = self.stamped_table(&request.table_name);
        if table.is_some() {
            project_table_stamp(
                &mut request.projection_expression,
                request.attributes_to_get.as_mut(),
                request.expression_attribute_names.as_ref(),
            );
        }
        let mut response = self
            .run_dynamo_admitted(
                ROUTED_DEFAULT_CONNECTION_ID,
                AdmissionClass::RangeRead,
                |dynamo| {
                    record_storage_operation("query", async move {
                        let response = dynamo.query(request).await?;
                        super::item_cost::returned_items(
                            "query",
                            "query",
                            response.items.as_deref().unwrap_or_default(),
                        );
                        Ok(response)
                    })
                },
            )
            .await?;
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::Query) {
            Self::check_items(plan, FaultPoint::Query, response.items.iter().flatten())?;
        }
        if let Some(table) = &table {
            verify_read_items(table, response.items.iter_mut().flatten())?;
        }
        Ok(response)
    }

    pub async fn scan(&self, mut request: ScanRequest) -> StorageResult<ScanResponse> {
        let table = self.stamped_table(&request.table_name);
        if table.is_some() {
            project_table_stamp(
                &mut request.projection_expression,
                request.attributes_to_get.as_mut(),
                request.expression_attribute_names.as_ref(),
            );
        }
        let mut response = self
            .run_dynamo_admitted(
                ROUTED_DEFAULT_CONNECTION_ID,
                AdmissionClass::RangeRead,
                |dynamo| {
                    record_storage_operation("scan_table", async move {
                        let response = dynamo.scan(request).await?;
                        super::item_cost::returned_items(
                            "scan_table",
                            "scan",
                            response.items.as_deref().unwrap_or_default(),
                        );
                        Ok(response)
                    })
                },
            )
            .await?;
        if let Some(table) = &table {
            verify_read_items(table, response.items.iter_mut().flatten())?;
        }
        Ok(response)
    }

    /// In single-table mode, checks and strips both images of every record
    /// against the table its stream ARN names.
    pub async fn get_records(
        &self,
        request: GetRecordsRequest,
    ) -> StorageResult<GetRecordsResponse> {
        let mut response = self
            .run_dynamo_admitted(
                ROUTED_DEFAULT_CONNECTION_ID,
                AdmissionClass::RangeRead,
                |dynamo| {
                    record_storage_operation("get_records", async move {
                        dynamo.get_records(request).await
                    })
                },
            )
            .await?;
        if self.single_table_mode_enabled() {
            // A page comes from one shard, so its records name one table.
            let mut known: Option<(String, TableName, TableStamp)> = None;
            for record in &mut response.records {
                let (table, stamp) = match &known {
                    Some((arn, table, stamp)) if *arn == record.event_source_arn => (table, *stamp),
                    _ => {
                        let table = stream_arn_table_name(&record.event_source_arn)?;
                        let stamp = TableStamp::of(&table);
                        let (_, table, stamp) =
                            known.insert((record.event_source_arn.clone(), table, stamp));
                        (&*table, *stamp)
                    }
                };
                let details = &mut record.dynamodb;
                for image in [details.old_image.as_mut(), details.new_image.as_mut()]
                    .into_iter()
                    .flatten()
                {
                    verify_stamped_map(table, stamp, image)?;
                }
            }
        }
        Ok(response)
    }
}
