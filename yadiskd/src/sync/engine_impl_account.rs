const ACCOUNT_KEY: &str = "account_uid";

/// Whether the token belongs to the account the index describes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum AccountCheck {
    Unknown,
    Same,
    Other { uid: String },
}

impl SyncEngine {
    fn account_check(&self) -> AccountCheck {
        self.account.lock().expect("account mutex poisoned").clone()
    }

    fn set_account_check(&self, check: AccountCheck) {
        *self.account.lock().expect("account mutex poisoned") = check;
    }

    /// Whether requests to the cloud are allowed.
    fn is_account_confirmed(&self) -> bool {
        self.token_provider.is_none() || self.account_check() == AccountCheck::Same
    }

    /// Makes sure that the index is only ever compared with the account it was
    /// made for. Asks the server once after each sign-in and start.
    pub async fn ensure_account(&self) -> Result<(), EngineError> {
        if self.is_account_confirmed() {
            return Ok(());
        }
        // Signing in waits, so the answer is about the current token.
        let _signing_in = tokio::select! {
            biased;
            _ = current_interrupt().cancelled_owned() => return Err(EngineError::Interrupted),
            guard = self.sign_in_lock.lock() => guard,
        };
        match self.account_check() {
            AccountCheck::Same => return Ok(()),
            AccountCheck::Other { .. } => return Err(EngineError::OtherAccount),
            AccountCheck::Unknown => {}
        }
        let known = self.index.get_meta(ACCOUNT_KEY).await?;
        let info = Box::pin(
            self.call_unchecked(|client| async move { client.get_disk_info().await }),
        )
        .await;
        let uid = match info {
            Ok(info) => {
                let uid = info.user.as_ref().and_then(|user| user.uid.clone());
                self.remember_disk_info(info);
                uid
            }
            // The token has no right to ask. Without an earlier answer there is
            // nothing to compare with.
            Err(err)
                if known.is_none() && has_api_status(&err, reqwest::StatusCode::FORBIDDEN) =>
            {
                None
            }
            Err(err) => return Err(err),
        };
        match (uid, known) {
            (Some(uid), Some(known)) if uid != known => {
                eprintln!("[yadiskd] signed in to another account, synchronization is paused");
                self.set_account_check(AccountCheck::Other { uid });
                return Err(EngineError::OtherAccount);
            }
            (Some(uid), None) => self.index.set_meta(ACCOUNT_KEY, &uid).await?,
            (None, Some(_)) => return Err(EngineError::UnknownAccount),
            _ => {}
        }
        self.set_account_check(AccountCheck::Same);
        Ok(())
    }

    /// Forgets everything known about the previous account and starts over with
    /// the current one. The files must have been moved away before.
    pub async fn start_over_with_current_account(&self) -> Result<(), EngineError> {
        {
            let _signing_in = self.sign_in_lock.lock().await;
            let AccountCheck::Other { uid } = self.account_check() else {
                return Err(EngineError::OperationFailed);
            };
            let _structure = self.structure_lock.lock().await;
            self.structure_epoch.fetch_add(1, Ordering::SeqCst);
            self.index.clear_for_account(ACCOUNT_KEY, &uid).await?;
            self.flush_index().await?;
            self.set_account_check(AccountCheck::Same);
        }
        self.refresh_disk_info_cache();
        Ok(())
    }

    /// Whether an operation is still being executed.
    pub fn is_working(&self) -> bool {
        !self
            .running_ops
            .lock()
            .expect("running ops mutex poisoned")
            .is_empty()
    }
}
