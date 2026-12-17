// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Each row is one successful SDK phase, not a whole upload or an HTTP request.
//! Concurrent part latencies can overlap. Their sum is not wall time.
use super::{Instant, InstrumentedObjectStore, Operation, RequestDetails};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use object_store::{
    MultipartUpload, ObjectStore, PutMultipartOptions, PutPayload, PutResult, Result,
    UploadPart, path::Path,
};
use parking_lot::Mutex;
use std::{
    future::Future,
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};

#[derive(Debug)]
struct Profile {
    requests: Arc<Mutex<Vec<RequestDetails>>>,
    location: Path,
}

impl Profile {
    fn record(&self, op: Operation, timestamp: DateTime<Utc>, duration: Duration) {
        self.requests.lock().push(RequestDetails {
            op,
            path: self.location.clone(),
            timestamp,
            duration_nanos: Arc::new(AtomicU64::new(duration.as_nanos() as u64)),
            size: None,
            range: None,
            extra_display: None,
        });
    }

    async fn observe<T>(
        &self,
        op: Operation,
        future: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let timestamp = Utc::now();
        let start = Instant::now();
        let result = future.await?;
        self.record(op, timestamp, start.elapsed());
        Ok(result)
    }
}

pub(super) async fn initiate(
    store: &InstrumentedObjectStore,
    location: &Path,
    opts: PutMultipartOptions,
) -> Result<Box<dyn MultipartUpload>> {
    let profile = Arc::new(Profile {
        requests: Arc::clone(&store.requests),
        location: location.clone(),
    });
    let inner = profile
        .observe(
            Operation::MultipartInit,
            store.inner.put_multipart_opts(location, opts),
        )
        .await?;
    Ok(Box::new(ProfiledUpload { profile, inner }))
}

#[derive(Debug)]
struct ProfiledUpload {
    profile: Arc<Profile>,
    inner: Box<dyn MultipartUpload>,
}

#[async_trait]
impl MultipartUpload for ProfiledUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let timestamp = Utc::now();
        let start = Instant::now();
        // Keep synchronous submission in call order, including for eager stores.
        let future = self.inner.put_part(data);
        let submission = start.elapsed();
        let profile = Arc::clone(&self.profile);
        Box::pin(async move {
            // Exclude the caller's delay between submission and first poll.
            let start = Instant::now();
            future.await?;
            profile.record(
                Operation::MultipartPart,
                timestamp,
                submission + start.elapsed(),
            );
            Ok(())
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.profile
            .observe(Operation::MultipartComplete, self.inner.complete())
            .await
    }

    async fn abort(&mut self) -> Result<()> {
        self.profile
            .observe(Operation::MultipartAbort, self.inner.abort())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{channel::oneshot, executor::block_on, poll};
    use std::collections::VecDeque;

    #[derive(Debug)]
    struct GatedUpload {
        submissions: Arc<Mutex<Vec<usize>>>,
        parts: VecDeque<oneshot::Receiver<Result<()>>>,
    }

    #[async_trait]
    impl MultipartUpload for GatedUpload {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            self.submissions.lock().push(data.content_length());
            let part = self.parts.pop_front().unwrap();
            Box::pin(async move { part.await.unwrap() })
        }

        async fn complete(&mut self) -> Result<PutResult> {
            Err(object_store::Error::Generic {
                store: "gated",
                source: "completion failed".into(),
            })
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn multipart_gated_parts_and_failed_commit_are_not_a_successful_put() {
        block_on(async {
            let (send_a, recv_a) = oneshot::channel();
            let (send_b, recv_b) = oneshot::channel();
            let submissions = Arc::new(Mutex::new(Vec::new()));
            let requests = Arc::new(Mutex::new(Vec::new()));
            let mut upload = ProfiledUpload {
                profile: Arc::new(Profile {
                    requests: Arc::clone(&requests),
                    location: Path::from("fixture"),
                }),
                inner: Box::new(GatedUpload {
                    submissions: Arc::clone(&submissions),
                    parts: [recv_a, recv_b].into(),
                }),
            };
            let mut a = upload.put_part(PutPayload::from_static(b"a"));
            let mut b = upload.put_part(PutPayload::from_static(b"bb"));
            // Submission is eager, not reordered to match first poll.
            assert_eq!(submissions.lock().as_slice(), [1, 2]);
            assert!(poll!(&mut b).is_pending());
            assert!(poll!(&mut a).is_pending());
            assert!(requests.lock().is_empty());
            send_b.send(Ok(())).unwrap();
            b.await.unwrap();
            assert_eq!(requests.lock().len(), 1);
            send_a.send(Ok(())).unwrap();
            a.await.unwrap();
            assert!(upload.complete().await.is_err());
            upload.abort().await.unwrap();
            let phases: Vec<_> = requests.lock().iter().map(|r| r.op).collect();
            assert_eq!(
                phases,
                [
                    Operation::MultipartPart,
                    Operation::MultipartPart,
                    Operation::MultipartAbort,
                ]
            );
        });
    }
}
