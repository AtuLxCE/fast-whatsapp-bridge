use bridge_core::{Choice, Outgoing, sign, verify};

#[test]
fn accepts_unicode_text_at_the_message_limit() {
    assert!(Outgoing::text("क".repeat(4096)).validate().is_ok());
    assert!(Outgoing::text("क".repeat(4097)).validate().is_err());
    assert!(Outgoing::text(" \n").validate().is_err());
}

#[test]
fn rejects_ambiguous_buttons() {
    let make = |id: &str, title: &str| Choice {
        id: id.into(),
        title: title.into(),
    };
    let buttons = Outgoing::Buttons {
        text: "Confirm?".into(),
        buttons: vec![make("confirm", "Confirm"), make("confirm", "Cancel")],
    };
    assert!(buttons.validate().is_err());
}

#[test]
fn callback_signature_authenticates_the_timestamp_and_exact_bytes() {
    let raw = br#"{"version":"1"}"#;
    let parts = &[b"123" as &[u8], b".", raw];
    let signature = sign("secret", parts);
    assert!(verify("secret", parts, &signature));
    assert!(!verify("secret", &[b"124", b".", raw], &signature));
    assert!(!verify(
        "secret",
        &[b"123", b".", br#"{ "version":"1" }"#],
        &signature
    ));
}
