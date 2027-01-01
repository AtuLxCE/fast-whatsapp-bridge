use bridge_core::{Choice, Incoming, Outgoing};
use bridge_whatsapp::{Event, decode, payload};
use serde_json::json;
use uuid::Uuid;

#[test]
fn webhook_batch_filters_number_and_accepts_sender_without_phone() {
    let webhook = json!({"object":"whatsapp_business_account","entry":[{"changes":[
        {"field":"messages","value":{"metadata":{"phone_number_id":"some-other-number"},"messages":[
            {"id":"foreign","from":"15555550000","timestamp":"1710000000","type":"text","text":{"body":"hello"}}
        ]}},
        {"field":"messages","value":{"metadata":{"phone_number_id":"main"},"messages":[
            {"id":"hidden","from_user_id":"US.1234567","timestamp":"1710000000","type":"interactive",
                "interactive":{"type":"list_reply","list_reply":{"id":"opaque"}}},
            {"id":"group","from":"15555550001","group_id":"group1","timestamp":"1710000000",
                "type":"text","text":{"body":"hello"}}
        ],"statuses":[{"id":"sent-id","status":"read","biz_opaque_callback_data":"ce17db61-8714-48f6-a81e-f2ebed011e54"}]}}
    ]}]});
    let events = decode(&serde_json::to_vec(&webhook).unwrap(), "main").unwrap();
    let [Event::Message(message), Event::Status(status)] = events.as_slice() else {
        panic!("expected exactly one message and one status");
    };
    assert_eq!(message.bsuid.as_deref(), Some("US.1234567"));
    assert!(message.phone.is_none());
    assert!(matches!(&message.message, Incoming::Selection { id } if id == "opaque"));
    assert_eq!(status.status, "read");
    assert!(status.correlation.is_some());
}

#[test]
fn interactive_payload_supports_the_two_recipient_addresses() {
    let id = Uuid::new_v4();
    let list = Outgoing::List {
        text: "Select a workspace".into(),
        button: "Workspaces".into(),
        rows: vec![Choice {
            id: "opaque".into(),
            title: "My shop".into(),
        }],
    };
    let body = payload("", Some("US.1234567"), id, &list);
    assert_eq!(body["recipient"], "US.1234567");
    assert!(body.get("to").is_none());
    assert_eq!(body["biz_opaque_callback_data"], id.to_string());
    assert_eq!(
        body["interactive"]["action"]["sections"][0]["rows"][0]["id"],
        "opaque"
    );
    let phone = payload("15555550000", None, id, &Outgoing::text("Hello"));
    assert_eq!(phone["to"], "15555550000");
    assert!(phone.get("recipient").is_none());
}
