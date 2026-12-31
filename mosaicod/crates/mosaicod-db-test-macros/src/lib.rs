//! Attribute for tests that need a migrated database.

use proc_macro::TokenStream;
use quote::quote;
use syn::{ItemFn, parse_macro_input};

/// Runs an async test with a fresh, migrated database pool.
///
/// The test must take one pool argument and return `()`.
/// The expansion calls `mosaicod_db::testing::run_test`, so the caller must depend on
/// `mosaicod-db` under its original crate name.
#[proc_macro_attribute]
pub fn test(args: TokenStream, input: TokenStream) -> TokenStream {
    let function = parse_macro_input!(input as ItemFn);
    expand(args.into(), function)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

fn expand(
    args: proc_macro2::TokenStream,
    mut function: ItemFn,
) -> syn::Result<proc_macro2::TokenStream> {
    if !args.is_empty() {
        return Err(syn::Error::new_spanned(
            args,
            "database tests take no attribute arguments",
        ));
    }
    if function.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            &function.sig,
            "database tests must be async",
        ));
    }
    let (outer_attrs, inner_attrs): (Vec<_>, Vec<_>) = function
        .attrs
        .into_iter()
        .partition(|attr| matches!(attr.style, syn::AttrStyle::Outer));
    function.attrs = inner_attrs;
    let vis = std::mem::replace(&mut function.vis, syn::Visibility::Inherited);
    let name = &function.sig.ident;
    Ok(quote! {
        #(#outer_attrs)*
        #[::core::prelude::v1::test]
        #vis fn #name() {
            #function
            ::mosaicod_db::testing::run_test(
                concat!(module_path!(), "::", stringify!(#name)),
                #name,
            );
        }
    })
}
