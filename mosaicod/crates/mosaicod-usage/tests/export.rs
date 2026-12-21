#![allow(unused_crate_dependencies)]

mod common;

use mosaicod_config::default;
use mosaicod_core::types;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
fn identity_reaches_the_endpoint_with_resource_attributes() {
    let installation_id = types::Uuid::new();

    let body = common::report(
        Some(installation_id.clone()),
        7,
        |when| {
            when.header("content-type", "application/x-protobuf")
                .header("user-agent", default::user_agent())
        },
        |reporter| reporter.emit_identity_event(),
    );

    let [resource_logs] = body.resource_logs.as_slice() else {
        panic!("expected one resource");
    };
    let resource = common::strings(&resource_logs.resource.as_ref().unwrap().attributes);
    assert_eq!(resource["service.name"], "mosaicod");
    assert_eq!(resource["service.version"], mosaicod_build::VERSION);
    assert_eq!(resource["mosaicod.edition"], common::EDITION);
    assert_eq!(resource["service.namespace"], installation_id.to_string());
    assert_eq!(
        resource["mosaicod.installation.id"],
        installation_id.to_string()
    );
    assert_eq!(resource["service.instance.id"], "7");
    assert_eq!(resource["os.name"], common::OS_NAME);
    assert_eq!(resource["os.version"], common::OS_VERSION);
    assert!(resource.contains_key("os.type"));
    assert!(resource.contains_key("host.arch"));

    let [scope_logs] = resource_logs.scope_logs.as_slice() else {
        panic!("expected one scope");
    };
    let [identity, shutdown] = scope_logs.log_records.as_slice() else {
        panic!("expected two records");
    };
    assert_eq!(identity.event_name, "mosaicod.identity");
    assert_eq!(shutdown.event_name, "mosaicod.shutdown");
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
fn unknown_installation_id_is_sent_as_the_nil_uuid() {
    let body = common::report(
        None,
        7,
        |when| when,
        |reporter| reporter.emit_identity_event(),
    );

    let [resource_logs] = body.resource_logs.as_slice() else {
        panic!("expected one resource");
    };
    let resource = common::strings(&resource_logs.resource.as_ref().unwrap().attributes);
    let nil = "00000000-0000-0000-0000-000000000000";
    assert_eq!(resource["service.namespace"], nil);
    assert_eq!(resource["mosaicod.installation.id"], nil);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
fn creation_times_are_resource_attributes_to_the_second() {
    let body = common::report(
        Some(types::Uuid::new()),
        7,
        |when| when,
        |reporter| reporter.emit_identity_event(),
    );

    let resource = common::strings(&body.resource_logs[0].resource.as_ref().unwrap().attributes);
    assert_eq!(
        resource["mosaicod.installation.creation_time"],
        "2023-11-14T22:13:20Z"
    );
    assert_eq!(resource["process.creation.time"], "2027-01-15T08:00:00Z");
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
fn unknown_installation_leaves_out_its_creation_time() {
    let body = common::report(
        None,
        7,
        |when| when,
        |reporter| reporter.emit_identity_event(),
    );

    let resource = common::strings(&body.resource_logs[0].resource.as_ref().unwrap().attributes);
    assert!(!resource.contains_key("mosaicod.installation.creation_time"));
    assert!(resource.contains_key("process.creation.time"));
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
fn only_dropping_the_last_clone_sends_the_shutdown_event() {
    let body = common::report(
        None,
        7,
        |when| when,
        |reporter| {
            let clone = reporter.clone();
            drop(reporter);
            clone.emit_identity_event();
        },
    );

    assert_eq!(
        event_names(&body),
        ["mosaicod.identity", "mosaicod.shutdown"]
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
fn heartbeat_reaches_the_endpoint() {
    let body = common::report(
        None,
        7,
        |when| when,
        |reporter| reporter.emit_heartbeat_event(),
    );

    assert_eq!(
        event_names(&body),
        ["mosaicod.heartbeat", "mosaicod.shutdown"]
    );
}

/// The event names of every record in `body`, in the order they were sent.
fn event_names(body: &ExportLogsServiceRequest) -> Vec<&str> {
    body.resource_logs
        .iter()
        .flat_map(|resource_logs| &resource_logs.scope_logs)
        .flat_map(|scope_logs| &scope_logs.log_records)
        .map(|record| record.event_name.as_str())
        .collect()
}
