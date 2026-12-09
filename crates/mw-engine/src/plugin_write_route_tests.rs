//! Plugin-backed Email/set writes must address provider-native message ids.
use super::*;
use crate::account::MailSubmitter;
use crate::backend::*;
use async_trait::async_trait;
use mw_store::{
    AccountKind, Credentials, MailboxUpsert, MessageUpsert, NewAccount, ServerKey, Store,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Recording {
    flags: Mutex<Vec<MessageRef>>,
    moves: Mutex<Vec<MessageRef>>,
    deletes: Mutex<Vec<MessageRef>>,
}

#[async_trait]
impl AccountBackend for Recording {
    fn uses_opaque_sync_cursor(&self) -> bool {
        true
    }
    async fn capabilities(&self) -> Result<BackendCaps> {
        Ok(BackendCaps {
            r#move: true,
            ..BackendCaps::default()
        })
    }
    async fn list_mailboxes(&self) -> Result<Vec<RawMailbox>> {
        Ok(Vec::new())
    }
    async fn sync_mailbox(&self, _: &RawMailboxRef, cursor: &SyncCursor) -> Result<MailboxDelta> {
        Ok(MailboxDelta {
            added: Vec::new(),
            removed: Vec::new(),
            flag_changes: Vec::new(),
            next_cursor: cursor.clone(),
        })
    }
    async fn fetch_raw(&self, _: &[MessageRef]) -> Result<Vec<RawMessage>> {
        Err(EngineError::Unsupported("fixture".into()))
    }
    async fn store_flags(&self, refs: &[MessageRef], _: &[Flag], _: &[Flag]) -> Result<()> {
        self.flags.lock().unwrap().extend_from_slice(refs);
        Ok(())
    }
    async fn move_messages(&self, refs: &[MessageRef], _: &RawMailboxRef) -> Result<MoveOutcome> {
        self.moves.lock().unwrap().extend_from_slice(refs);
        Ok(MoveOutcome::RederiveByMessageId)
    }
    async fn append(&self, _: &RawMailboxRef, _: &[u8], _: &[Flag]) -> Result<MessageRef> {
        Err(EngineError::Unsupported("fixture".into()))
    }
    async fn expunge_messages(&self, refs: &[MessageRef]) -> Result<()> {
        self.deletes.lock().unwrap().extend_from_slice(refs);
        Ok(())
    }
    async fn watch(&self, _: ChangeSink) -> Result<WatchHandle> {
        Err(EngineError::Unsupported("fixture".into()))
    }
}
struct NoSend;
#[async_trait]
impl MailSubmitter for NoSend {
    async fn submit(&self, _: mw_smtp::Outgoing) -> Result<mw_smtp::SubmissionResult> {
        panic!("no submission")
    }
}

async fn set(engine: &Engine, account: &str, patch: Value) -> Value {
    engine
        .handle_jmap(
            account,
            &json!({
                "methodCalls": [["Email/set", patch, "set"]]
            }),
        )
        .await["methodResponses"][0][1]
        .clone()
}

#[tokio::test]
async fn plugin_flags_move_and_destroy_reach_native_id() {
    let store = Store::open_in_memory(ServerKey::generate()).await.unwrap();
    let account = store
        .create_account(
            &NewAccount {
                kind: AccountKind::Imap,
                host: "graph.invalid",
                port: 443,
                tls: "implicit",
                username: "owner@fixture.invalid",
                sync_policy_json: "{}",
            },
            &Credentials {
                username: "owner@fixture.invalid".into(),
                password: "fixture".into(),
            },
        )
        .await
        .unwrap();
    let mut boxes = Vec::new();
    for name in ["INBOX", "Archive"] {
        boxes.push(
            store
                .upsert_mailbox(&MailboxUpsert {
                    account_id: &account,
                    name,
                    role: None,
                    uidvalidity: 1,
                    uidnext: 1,
                    highestmodseq: 0,
                    total: 0,
                    unread: 0,
                    parent_id: None,
                })
                .await
                .unwrap(),
        );
    }
    let id = store
        .upsert_message(&MessageUpsert {
            account_id: &account,
            mailbox_id: &boxes[0],
            uid: 7,
            uidvalidity: 0,
            message_id: Some("<native@fixture.invalid>"),
            thread_id: None,
            internaldate: None,
            size: 1,
            flags_json: "[]",
            envelope: Some(b"{}"),
            blob_ref: None,
        })
        .await
        .unwrap();
    store
        .record_uidl(&account, "immutable-graph-id", &id)
        .await
        .unwrap();
    let backend = Arc::new(Recording::default());
    let engine = Engine::new(store);
    engine.register_plugin_backend(
        account.clone(),
        "bridge-graph",
        AccountRuntime::new(backend.clone(), Arc::new(NoSend), "owner@fixture.invalid"),
    );
    let native = MessageRef::Plugin {
        raw: "immutable-graph-id".into(),
    };

    let flags = set(
        &engine,
        &account,
        json!({
            "accountId": account,
            "update": { id.clone(): { "keywords/$seen": true } }
        }),
    )
    .await;
    assert!(flags["updated"].get(&id).is_some(), "{flags}");
    assert_eq!(*backend.flags.lock().unwrap(), vec![native.clone()]);

    let moved = set(
        &engine,
        &account,
        json!({
            "accountId": account,
            "update": { id.clone(): { "mailboxIds": { boxes[1].clone(): true } } }
        }),
    )
    .await;
    assert!(moved["updated"].get(&id).is_some(), "{moved}");
    assert_eq!(*backend.moves.lock().unwrap(), vec![native.clone()]);
    assert_eq!(
        engine.store().get_message(&id).await.unwrap().mailbox_id,
        boxes[1]
    );

    let deleted = set(
        &engine,
        &account,
        json!({
            "accountId": account,
            "destroy": [id.clone()]
        }),
    )
    .await;
    assert_eq!(deleted["destroyed"], json!([id]), "{deleted}");
    assert_eq!(*backend.deletes.lock().unwrap(), vec![native]);
    engine.store().close().await;
}
