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

#[cfg(test)]
mod tests {
    use quote::quote;
    use syn::parse_quote;

    use super::expand;

    #[test]
    fn expands_to_a_test_using_the_consumer_path() {
        let function = parse_quote! {
            #[cfg_attr(miri, ignore)]
            pub(crate) async fn migrated(pool: db::testing::Pool) {
                #![allow(unused_variables)]
                check(pool).await;
            }
        };
        let expanded = expand(proc_macro2::TokenStream::new(), function).unwrap();
        let expected = quote! {
            #[cfg_attr(miri, ignore)]
            #[::core::prelude::v1::test]
            pub(crate) fn migrated() {
                async fn migrated(pool: db::testing::Pool) {
                    #![allow(unused_variables)]
                    check(pool).await;
                }
                ::mosaicod_db::testing::run_test(
                    concat!(module_path!(), "::", stringify!(migrated)),
                    migrated,
                );
            }
        };
        assert_eq!(expanded.to_string(), expected.to_string());
    }

    #[test]
    fn rejects_attribute_arguments() {
        let error = expand(
            quote!(fixtures),
            parse_quote!(
                async fn migrated(pool: db::testing::Pool) {}
            ),
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "database tests take no attribute arguments"
        );
    }

    #[test]
    fn rejects_synchronous_tests() {
        let error = expand(
            proc_macro2::TokenStream::new(),
            parse_quote!(
                fn migrated(pool: db::testing::Pool) {}
            ),
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "database tests must be async");
    }
}
