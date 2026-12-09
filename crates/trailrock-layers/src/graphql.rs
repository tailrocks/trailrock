//! GraphQL adapter (feature `juniper`): how a resolver reaches the operation of its request.

use crate::operation::OperationContext;

/// Implemented by the `juniper` context type of a service. The service builds the context per
/// request from the operation that the edge layer minted ([`crate::edge::Operation`], feature
/// `axum`) and the resolvers read it, for example to stamp a transaction or to start a child
/// operation with [`OperationContext::child`].
pub trait HasOperation: juniper::Context {
    /// The operation of this request.
    fn operation(&self) -> &OperationContext;
}

#[cfg(test)]
mod tests {
    use juniper::{
        DefaultScalarValue, EmptyMutation, EmptySubscription, RootNode, Value, Variables,
        graphql_object,
    };

    use super::*;

    struct Ctx {
        operation: OperationContext,
    }

    impl juniper::Context for Ctx {}

    impl HasOperation for Ctx {
        fn operation(&self) -> &OperationContext {
            &self.operation
        }
    }

    struct Query;

    #[graphql_object]
    #[graphql(context = Ctx, scalar = DefaultScalarValue)]
    impl Query {
        fn operation_id(#[graphql(context)] ctx: &Ctx) -> String {
            ctx.operation().id.to_string()
        }
    }

    #[test]
    fn resolver_reads_the_operation() {
        let ctx = Ctx {
            operation: OperationContext::mint(),
        };
        let schema = RootNode::new(
            Query,
            EmptyMutation::<Ctx>::new(),
            EmptySubscription::<Ctx>::new(),
        );
        let (data, errors) = juniper::execute_sync(
            "{ operationId }",
            None,
            &schema,
            &Variables::<DefaultScalarValue>::new(),
            &ctx,
        )
        .unwrap();
        assert!(errors.is_empty());
        assert_eq!(
            data.as_object_value()
                .unwrap()
                .get_field_value("operationId"),
            Some(&Value::scalar(ctx.operation.id.to_string()))
        );
    }
}
