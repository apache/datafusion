// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Data that callers attach to a [`PartitionedFile`](crate::PartitionedFile).

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt::{self, Debug, Formatter};
use std::hash::BuildHasherDefault;
use std::sync::Arc;

use datafusion_common::extensions::IdHasher;

#[cfg(feature = "proto")]
use datafusion_common::{Result, not_impl_err};

#[cfg(feature = "proto")]
pub use crate::proto::registry::FileExtensionFromProto;
#[cfg(feature = "proto")]
#[doc(hidden)]
pub use crate::proto::registry::decode_custom_file_extension;

/// Data that a caller attaches to a file with
/// [`PartitionedFile::with_extension`](crate::PartitionedFile::with_extension),
/// for the reader of that file.
///
/// Serializing a scan is an error unless each extension of its files implements
/// `try_to_proto`, because an extension can change the rows that the scan returns.
///
/// ```
/// # use datafusion_datasource::PartitionedFile;
/// # use datafusion_datasource::file_extension::FileExtension;
/// /// Rows that a custom reader must not return.
/// struct DeletedRows(Vec<u32>);
///
/// impl FileExtension for DeletedRows {}
///
/// let file = PartitionedFile::new("data.parquet", 1024)
///     .with_extension(DeletedRows(vec![3, 7]));
/// assert_eq!(file.extension::<DeletedRows>().unwrap().0, [3, 7]);
/// ```
#[expect(private_bounds)]
pub trait FileExtension: private::TypeName + Any + Send + Sync {
    /// Serialize this extension.
    ///
    /// A type that DataFusion does not define returns
    /// [`FileExtensionFromProto::custom_node`].
    ///
    /// * `Ok(Some(node))`: the decoded scan has this extension.
    /// * `Ok(None)`: the decoded scan does not have this extension. Return it only
    ///   if the rows are the same without it, for example because it is a cache.
    /// * `Err(_)`, the default: the scan cannot be serialized.
    #[cfg(feature = "proto")]
    fn try_to_proto(
        &self,
        _ctx: &datafusion_physical_plan::proto::ExecutionPlanEncodeCtx<'_>,
    ) -> Result<Option<datafusion_proto_models::protobuf::FileExtensionNode>> {
        not_impl_err!(
            "{} does not implement FileExtension::try_to_proto. Return Ok(None) from it \
             if a scan without the extension returns the same rows",
            self.type_name()
        )
    }
}

mod private {
    /// The name of the concrete type of an extension, for error messages, `Debug`
    /// output, and a stable encoding order.
    ///
    /// It must be a method of the trait object, because
    /// `std::any::type_name_of_val` returns `dyn FileExtension` for an erased value.
    /// It is private because it is only a diagnostic: the blanket impl covers every
    /// type, and other crates cannot call or override it.
    ///
    /// Do not import this trait. The blanket impl also covers `Arc`, so with the
    /// import `arc.type_name()` returns the name of the `Arc`.
    pub(crate) trait TypeName {
        fn type_name(&self) -> &'static str;
    }

    impl<T> TypeName for T {
        fn type_name(&self) -> &'static str {
            std::any::type_name::<T>()
        }
    }
}

/// The extensions of one file, at most one for each Rust type.
///
/// Cloning is cheap, because the values are reference-counted.
#[derive(Clone, Default)]
pub struct FileExtensions {
    inner: HashMap<TypeId, Arc<dyn FileExtension>, BuildHasherDefault<IdHasher>>,
}

impl FileExtensions {
    /// Create an empty map.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns true if no extensions are set.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Number of extensions set.
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Insert an extension. Returns the previous value of the same type, if any.
    pub fn insert<T: FileExtension>(&mut self, value: T) -> Option<Arc<T>> {
        self.insert_arc(Arc::new(value))
    }

    /// [`Self::insert`] for a value that is already in an [`Arc`], for example to
    /// share it between files.
    pub fn insert_arc<T: FileExtension>(&mut self, value: Arc<T>) -> Option<Arc<T>> {
        self.insert_dyn(value).map(downcast)
    }

    /// [`Self::insert_arc`] for a value whose type is erased. The key is the
    /// concrete type of the value.
    pub fn insert_dyn(
        &mut self,
        value: Arc<dyn FileExtension>,
    ) -> Option<Arc<dyn FileExtension>> {
        self.inner.insert(value.as_ref().type_id(), value)
    }

    /// Borrow the extension of type `T`, if set.
    pub fn get<T: FileExtension>(&self) -> Option<&T> {
        let value: &dyn Any = self.inner.get(&TypeId::of::<T>())?.as_ref();
        value.downcast_ref()
    }

    /// Get a cloned `Arc<T>` of the extension, if set.
    pub fn get_arc<T: FileExtension>(&self) -> Option<Arc<T>> {
        self.inner
            .get(&TypeId::of::<T>())
            .map(|value| downcast(Arc::clone(value)))
    }

    /// Returns true if an extension of type `T` is set.
    pub fn contains<T: FileExtension>(&self) -> bool {
        self.inner.contains_key(&TypeId::of::<T>())
    }

    /// Merge entries from `other` into `self`. Entries in `other` take
    /// precedence over existing entries with the same type.
    pub fn merge(&mut self, other: &FileExtensions) {
        self.inner
            .extend(other.inner.iter().map(|(id, v)| (*id, Arc::clone(v))));
    }

    /// Iterate over the extensions, in arbitrary order.
    pub fn iter(&self) -> impl Iterator<Item = &Arc<dyn FileExtension>> {
        self.inner.values()
    }
}

fn downcast<T: FileExtension>(value: Arc<dyn FileExtension>) -> Arc<T> {
    let value: Arc<dyn Any + Send + Sync> = value;
    Arc::downcast(value).expect("the key is the type of the value")
}

impl Debug for FileExtensions {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_set()
            .entries(self.iter().map(|value| value.type_name()))
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    struct A(u32);
    impl FileExtension for A {}

    #[derive(Debug, PartialEq)]
    struct B(u32);
    impl FileExtension for B {}

    #[test]
    fn values_are_keyed_by_their_concrete_type() {
        let mut extensions = FileExtensions::new();
        assert_eq!(extensions.insert(A(1)), None);
        let erased: Arc<dyn FileExtension> = Arc::new(B(2));
        assert!(extensions.insert_dyn(erased).is_none());
        assert_eq!(extensions.len(), 2);
        assert_eq!(extensions.get::<B>(), Some(&B(2)));

        assert_eq!(extensions.insert(A(3)).as_deref(), Some(&A(1)));
        assert_eq!(extensions.get_arc::<A>().as_deref(), Some(&A(3)));
        assert_eq!(extensions.len(), 2);
    }

    #[test]
    fn debug_shows_the_concrete_type() {
        let mut extensions = FileExtensions::new();
        extensions.insert(A(1));
        assert_eq!(
            format!("{extensions:?}"),
            format!("{{{:?}}}", std::any::type_name::<A>())
        );
    }

    #[test]
    fn merge_prefers_the_other_map() {
        let mut left = FileExtensions::new();
        left.insert(A(1));
        left.insert(B(1));
        let mut right = FileExtensions::new();
        right.insert(B(2));
        left.merge(&right);
        assert_eq!(left.get::<A>(), Some(&A(1)));
        assert_eq!(left.get::<B>(), Some(&B(2)));
        assert_eq!(left.len(), 2);
    }
}
