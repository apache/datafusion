// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

pub mod extension_options;

use datafusion_common::config::{
    ConfigEntry, ConfigExtension, ConfigOptions, ExtensionOptions, TableOptions,
};
use datafusion_common::{DataFusionError, Result};
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;

use crate::config::extension_options::FFI_ExtensionOptions;

/// A stable struct for sharing [`ConfigOptions`] across FFI boundaries.
///
/// Accessing FFI extension options require a slightly different pattern
/// than local extensions. The trait [`ExtensionOptionsFFIProvider`] can
/// be used to simplify accessing FFI extensions.
#[repr(C)]
#[derive(Debug, Clone)]
pub struct FFI_ConfigOptions {
    base_options: SVec<(SString, SString)>,

    extensions: FFI_ExtensionOptions,
}

/// Splits `entries` into the built-in options, whose keys start with
/// `builtin` (`datafusion.` or `format.`), and the extensions' options, whose
/// full keys go into one [`FFI_ExtensionOptions`].
fn split_entries(
    entries: Vec<ConfigEntry>,
    builtin: &str,
) -> (SVec<(SString, SString)>, FFI_ExtensionOptions) {
    let mut base_options = SVec::new();
    let mut extensions = FFI_ExtensionOptions::default();
    for entry in entries {
        let Some(value) = entry.value else { continue };
        if entry.key.starts_with(builtin) {
            base_options.push((entry.key.into(), value.into()));
        } else {
            extensions
                .set(entry.key.as_str(), value.as_str())
                .expect("FFI_ExtensionOptions set should always return Ok");
        }
    }
    (base_options, extensions)
}

impl From<&ConfigOptions> for FFI_ConfigOptions {
    fn from(options: &ConfigOptions) -> Self {
        let (base_options, extensions) = split_entries(options.entries(), "datafusion.");
        Self {
            base_options,
            extensions,
        }
    }
}

impl TryFrom<FFI_ConfigOptions> for ConfigOptions {
    type Error = DataFusionError;
    fn try_from(ffi_options: FFI_ConfigOptions) -> Result<Self, Self::Error> {
        let mut options = ConfigOptions::default();
        options.extensions.insert(ffi_options.extensions);

        for kv_tuple in ffi_options.base_options.iter() {
            options.set(kv_tuple.0.as_str(), kv_tuple.1.as_str())?;
        }

        Ok(options)
    }
}

pub trait ExtensionOptionsFFIProvider {
    /// Extract a [`ConfigExtension`]. This method should attempt to first extract
    /// the extension from the local options when possible. Should that fail, it
    /// should attempt to extract the FFI options and then convert them to the
    /// desired [`ConfigExtension`].
    fn local_or_ffi_extension<C: ConfigExtension + Clone + Default>(&self) -> Option<C>;
}

impl ExtensionOptionsFFIProvider for ConfigOptions {
    fn local_or_ffi_extension<C: ConfigExtension + Clone + Default>(&self) -> Option<C> {
        self.extensions
            .get::<C>()
            .map(|v| v.to_owned())
            .or_else(|| {
                self.extensions
                    .get::<FFI_ExtensionOptions>()
                    .and_then(|ffi_ext| ffi_ext.to_extension().ok())
            })
    }
}

impl ExtensionOptionsFFIProvider for TableOptions {
    fn local_or_ffi_extension<C: ConfigExtension + Clone + Default>(&self) -> Option<C> {
        self.extensions
            .get::<C>()
            .map(|v| v.to_owned())
            .or_else(|| {
                self.extensions
                    .get::<FFI_ExtensionOptions>()
                    .and_then(|ffi_ext| ffi_ext.to_extension().ok())
            })
    }
}

/// A stable struct for sharing [`TableOptions`] across FFI boundaries.
///
/// Accessing FFI extension options require a slightly different pattern
/// than local extensions. The trait [`ExtensionOptionsFFIProvider`] can
/// be used to simplify accessing FFI extensions.
#[repr(C)]
#[derive(Debug, Clone)]
pub struct FFI_TableOptions {
    base_options: SVec<(SString, SString)>,

    extensions: FFI_ExtensionOptions,
}

impl From<&TableOptions> for FFI_TableOptions {
    fn from(options: &TableOptions) -> Self {
        let (base_options, extensions) = split_entries(options.entries(), "format.");
        Self {
            base_options,
            extensions,
        }
    }
}

impl TryFrom<FFI_TableOptions> for TableOptions {
    type Error = DataFusionError;
    fn try_from(ffi_options: FFI_TableOptions) -> Result<Self, Self::Error> {
        let mut options = TableOptions::default();
        options.extensions.insert(ffi_options.extensions);

        for kv_tuple in ffi_options.base_options.iter() {
            options.set(kv_tuple.0.as_str(), kv_tuple.1.as_str())?;
        }

        Ok(options)
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;

    use datafusion_common::config::{
        ConfigEntry, ConfigExtension, ConfigOptions, ExtensionOptions,
    };

    use super::{ExtensionOptionsFFIProvider, FFI_ConfigOptions};

    /// An extension like Ballista's: `entries` returns full keys, `set` takes
    /// relative ones.
    #[derive(Default, Debug, Clone)]
    struct FullKeyConfig {
        job_name: Option<String>,
    }

    impl ExtensionOptions for FullKeyConfig {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }

        fn cloned(&self) -> Box<dyn ExtensionOptions> {
            Box::new(self.clone())
        }

        fn set(&mut self, key: &str, value: &str) -> datafusion_common::Result<()> {
            assert_eq!(key, "job.name");
            self.job_name = Some(value.to_owned());
            Ok(())
        }

        fn entries(&self) -> Vec<ConfigEntry> {
            vec![ConfigEntry {
                key: format!("{}.job.name", Self::PREFIX),
                value: self.job_name.clone(),
                description: "",
            }]
        }
    }

    impl ConfigExtension for FullKeyConfig {
        const PREFIX: &'static str = "full_key";
    }

    #[test]
    fn full_key_extension_crosses_the_boundary() -> datafusion_common::Result<()> {
        let mut options = ConfigOptions::default();
        options.extensions.insert(FullKeyConfig::default());
        options.set("full_key.job.name", "nightly")?;

        let ffi_options = FFI_ConfigOptions::from(&options);
        let foreign = ConfigOptions::try_from(ffi_options)?;

        let returned: FullKeyConfig = foreign
            .local_or_ffi_extension()
            .expect("foreign options have the extension");
        assert_eq!(returned.job_name.as_deref(), Some("nightly"));
        Ok(())
    }
}
