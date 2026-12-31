// SPDX-License-Identifier: Apache-2.0
//! gRPC `Status` and local refusals to the existing error envelope (PD4).

use stair_wire::{ErrorCode, INSTANCE_BOUND_PREFIX, INSTANCE_OVER_LIMIT_PREFIX};
use tonic::{Code, Status};

use crate::rest::error::{ErrorResponse, OVER_LIMIT_HINT, error_json};
use crate::rest::reply::JSON_CONTENT_TYPE;

const STALE_PREFIX: &str = "base_revision is stale; current=";

fn envelope(
    status: u16,
    code: &str,
    message: &str,
    details: Option<&str>,
    hint: &str,
    retryable: &str,
    extra: Vec<(&str, String)>,
) -> ErrorResponse {
    let mut headers = vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())];
    headers.extend(extra.into_iter().map(|(k, v)| (k.to_owned(), v)));
    ErrorResponse {
        status,
        headers,
        body: error_json(code, message, details, hint, retryable, None),
    }
}

pub fn status_response(status: &Status) -> ErrorResponse {
    let message = status.message();
    match status.code() {
        Code::InvalidArgument => envelope(
            400,
            "invalid_config",
            message,
            None,
            "Fix the document or headers and send it again.",
            "no",
            vec![],
        ),
        Code::NotFound => not_found(),
        // Only the controller's deploy refusal (PD14); its wrong-caller refusal stays a fault.
        Code::PermissionDenied if message.starts_with(stair_wire::DEPLOY_REFUSED_PREFIX) => {
            envelope(
                403,
                stair_wire::ErrorCode::DeployRefused.as_str(),
                message,
                None,
                "An org admin applies this change.",
                "no",
                vec![],
            )
        }
        Code::Aborted => match message.strip_prefix(STALE_PREFIX) {
            Some(rest) => {
                let token = rest.split_whitespace().next().unwrap_or("");
                envelope(
                    412,
                    "revision_stale",
                    message,
                    Some(token),
                    "The stored document changed. Pull it again, merge your edit, and apply.",
                    "no",
                    vec![("ETag", format!("\"{token}\""))],
                )
            }
            None => envelope(
                409,
                "apply_partial",
                message,
                None,
                "Some hops committed. Send the same document again; it converges.",
                "with_care",
                vec![],
            ),
        },
        // The single-org refusals (P13.7 A4-D10) are told apart by their prefix.
        Code::FailedPrecondition if message.starts_with(INSTANCE_OVER_LIMIT_PREFIX) => envelope(
            409,
            ErrorCode::InstanceOverLimit.as_str(),
            message,
            None,
            OVER_LIMIT_HINT,
            "no",
            vec![],
        ),
        Code::FailedPrecondition if message.starts_with(INSTANCE_BOUND_PREFIX) => {
            let bound = &message[INSTANCE_BOUND_PREFIX.len()..];
            envelope(
                409,
                ErrorCode::InstanceBound.as_str(),
                message,
                None,
                &format!(
                    "This installation serves org `{bound}`. Running more orgs needs stair Enterprise."
                ),
                "no",
                vec![],
            )
        }
        Code::FailedPrecondition => envelope(
            409,
            "apply_blocked",
            message,
            None,
            "The org cannot take this change now. Resolve the named blocker, then apply.",
            "no",
            vec![],
        ),
        Code::AlreadyExists => envelope(
            409,
            "already_exists",
            message,
            None,
            "The org already has a document. Pull it, edit it, and apply with its revision.",
            "no",
            vec![],
        ),
        Code::DeadlineExceeded | Code::Cancelled => envelope(
            504,
            "timeout",
            "The controller did not answer in time.",
            None,
            "The call took longer than the deadline and may be partly done. For an apply, run the same command again; it resumes.",
            "with_care",
            vec![],
        ),
        Code::Unavailable => envelope(
            503,
            "unavailable",
            "The controller is unavailable.",
            None,
            "Retry the same request after a short delay.",
            "yes",
            vec![("Retry-After", "1".to_owned())],
        ),
        _ => envelope(
            500,
            "internal",
            "Internal error.",
            None,
            "Retrying will not help. Report this to the operator.",
            "no",
            vec![],
        ),
    }
}

pub fn not_found() -> ErrorResponse {
    envelope(
        404,
        "not_found",
        "The organization was not found.",
        None,
        "Check the organization name.",
        "no",
        vec![],
    )
}

pub fn unauthorized() -> ErrorResponse {
    envelope(
        401,
        "unauthorized",
        "The admin token is missing or wrong.",
        None,
        "Send Authorization: Bearer <admin token>.",
        "no",
        vec![("WWW-Authenticate", "Bearer".to_owned())],
    )
}

pub fn method_not_allowed(allow: &str) -> ErrorResponse {
    envelope(
        405,
        "method_not_allowed",
        "This method is not allowed here.",
        None,
        "Use a method named in the Allow header.",
        "no",
        vec![("Allow", allow.to_owned())],
    )
}

pub fn precondition_required() -> ErrorResponse {
    envelope(
        428,
        "precondition_required",
        "A PUT needs If-Match or If-None-Match.",
        None,
        "Send If-Match: \"<revision>\" from a pull, or If-None-Match: * for a first apply.",
        "no",
        vec![],
    )
}

pub fn invalid_config(message: &str) -> ErrorResponse {
    envelope(
        400,
        "invalid_config",
        message,
        None,
        "Fix the request and send it again.",
        "no",
        vec![],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapped(code: Code) -> (u16, String) {
        let reply = status_response(&Status::new(code, "x"));
        (reply.status, reply.body)
    }

    #[test]
    fn status_deadline_and_cancelled_are_one_retryable_504() {
        for code in [Code::DeadlineExceeded, Code::Cancelled] {
            let (http, body) = mapped(code);
            assert_eq!(http, 504, "{code:?}");
            assert!(body.contains("\"code\":\"timeout\""), "{body}");
            assert!(body.contains("\"retryable\":\"with_care\""), "{body}");
            assert!(body.contains("run the same command again"), "{body}");
        }
    }

    #[test]
    fn status_other_codes_keep_their_mapping() {
        assert_eq!(mapped(Code::Internal).0, 500);
        assert_eq!(mapped(Code::PermissionDenied).0, 500);
        let unavailable = status_response(&Status::unavailable("x"));
        assert_eq!(unavailable.status, 503);
        assert!(
            unavailable
                .headers
                .iter()
                .any(|(k, v)| k == "Retry-After" && v == "1")
        );
    }

    #[test]
    fn status_already_exists_is_a_409_that_keeps_the_controller_message() {
        let reply = status_response(&Status::already_exists(
            "org `alpha` already has a document; send base_revision=sha256:ab",
        ));
        assert_eq!(reply.status, 409);
        assert!(reply.body.contains("\"code\":\"already_exists\""));
        assert!(reply.body.contains("send base_revision=sha256:ab"));
    }

    #[test]
    fn single_org_failed_preconditions_split_by_prefix() {
        for (message, code, hint) in [
            (
                "instance_bound: acme",
                "instance_bound",
                "serves org `acme`.",
            ),
            (
                "instance_over_limit: acme, beta",
                "instance_over_limit",
                "Drop or destroy all but one",
            ),
            ("a blocker", "apply_blocked", "Resolve the named blocker"),
        ] {
            let reply = status_response(&Status::failed_precondition(message));
            assert_eq!(reply.status, 409, "{message}");
            let body = &reply.body;
            assert!(body.contains(&format!("\"code\":\"{code}\"")), "{body}");
            assert!(body.contains(hint), "{body}");
            assert!(body.contains("\"retryable\":\"no\""), "{body}");
        }
    }

    #[test]
    fn deploy_refused_status_is_a_403_only_for_the_prefixed_refusal() {
        let refused = status_response(&Status::permission_denied(
            "deploy refused: sinks changed; an org admin applies this change",
        ));
        assert_eq!(refused.status, 403);
        assert!(
            refused.body.contains("\"code\":\"deploy_refused\""),
            "{}",
            refused.body
        );
        assert!(
            refused.body.contains("\"retryable\":\"no\""),
            "{}",
            refused.body
        );
        assert!(
            refused.body.contains("An org admin applies this change."),
            "{}",
            refused.body
        );
        assert!(refused.body.contains("sinks changed"), "{}", refused.body);

        let other = status_response(&Status::permission_denied("not allowed for this caller"));
        assert_eq!(other.status, 500);
        assert!(
            other.body.contains("\"code\":\"internal\""),
            "{}",
            other.body
        );
    }
}
