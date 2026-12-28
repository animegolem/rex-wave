use super::wire::{HttpError, HttpMethod, RequestHeaders};
use rex_wave_api::http_guard::{
    is_json_content_type, is_loopback_host, is_matching_loopback_origin, strip_bearer,
};
use rex_wave_api::room::{RoomId, RoomRef};
use rex_wave_api::*;
use rex_wave_runtime::{Router, can_read_visible_in, mask_unauthorized_as_not_found};
use rex_wave_transport::{Authenticator, Credential};

pub(super) fn validate_security_headers(
    method: HttpMethod,
    headers: &RequestHeaders,
) -> Result<(), HttpError> {
    if let Some(dup) = headers.duplicate_security_header {
        return Err(HttpError::new(
            "400 Bad Request",
            "invalid",
            format!("duplicate {dup} header"),
        ));
    }

    let host = headers
        .host
        .as_deref()
        .ok_or_else(|| HttpError::new("400 Bad Request", "invalid", "missing Host header"))?;
    if !is_loopback_host(host) {
        return Err(HttpError::new(
            "403 Forbidden",
            "forbidden_host",
            "Host header must target loopback",
        ));
    }

    if let Some(origin) = headers.origin.as_deref()
        && !is_matching_loopback_origin(origin, host)
    {
        return Err(HttpError::new(
            "403 Forbidden",
            "forbidden_origin",
            "Origin header must match loopback Host",
        ));
    }

    if let Some(site) = headers.sec_fetch_site.as_deref() {
        let trimmed = site.trim();
        if !trimmed.eq_ignore_ascii_case("same-origin") && !trimmed.eq_ignore_ascii_case("none") {
            return Err(HttpError::new(
                "403 Forbidden",
                "forbidden_fetch_site",
                "Sec-Fetch-Site must be same-origin or none",
            ));
        }
    }

    if method.is_mutating() {
        let json_ct = headers
            .content_type
            .as_deref()
            .is_some_and(is_json_content_type);
        let custom_hdr = headers
            .x_rex_wave
            .as_deref()
            .is_some_and(|v| v.trim() == "1");
        if !json_ct && !custom_hdr {
            return Err(HttpError::new(
                "415 Unsupported Media Type",
                "unsupported_media_type",
                "mutating requests require Content-Type: application/json or X-Rex-Wave: 1",
            ));
        }
    }

    Ok(())
}

pub(super) fn authenticate_request(
    headers: &RequestHeaders,
    auth: &dyn Authenticator,
    operator: &SeatName,
    allow_unauthenticated_operator: bool,
) -> Result<(Principal, Option<BbThreadId>), HttpError> {
    let Some(raw_auth) = headers.authorization.as_deref() else {
        if !allow_unauthenticated_operator {
            return Err(HttpError::new(
                "401 Unauthorized",
                "unauthorized",
                "Authorization: Bearer <token> required",
            ));
        }
        return Ok((
            Principal::Operator {
                seat: operator.clone(),
            },
            None,
        ));
    };
    let Some(token) = strip_bearer(raw_auth) else {
        return Err(HttpError::new(
            "401 Unauthorized",
            "unauthorized",
            "Authorization header must use Bearer <token>",
        ));
    };
    auth.authenticate_session(
        None,
        &Credential::Token {
            token: token.to_owned(),
        },
    )
    .map_err(|_| {
        HttpError::new(
            "401 Unauthorized",
            "unauthorized",
            "invalid or revoked bearer token",
        )
    })
}

pub(super) fn mask_err(err: ApiError, resource: &str) -> HttpError {
    HttpError::from_api(mask_unauthorized_as_not_found(err, resource))
}

pub(super) fn check_room_visible(
    router: &Router,
    principal: &Principal,
    room_ref: &RoomRef,
    raw_label: &str,
) -> Result<RoomId, HttpError> {
    let room_id = router
        .read
        .resolve_room_ref(room_ref, principal)
        .map_err(HttpError::from_api)?;
    can_read_visible_in(
        principal,
        &StreamId::Room {
            room: room_id.clone(),
        },
        &router.read.journal,
        Some(&router.read.sidebar),
        format!("room {raw_label}"),
    )
    .map_err(HttpError::from_api)?;
    Ok(room_id)
}

pub(super) fn resolve_visible_room(
    router: &Router,
    principal: &Principal,
    raw: &str,
) -> Result<(RoomRef, RoomId), HttpError> {
    let room_ref = parse_http_room_ref(raw).map_err(HttpError::from_api)?;
    let room_id = check_room_visible(router, principal, &room_ref, raw)?;
    Ok((room_ref, room_id))
}

pub fn parse_http_principal(raw: &str) -> Result<Principal, ApiError> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("operator:") {
        return Ok(Principal::Operator {
            seat: crate::parse_seat_handle(rest)?,
        });
    }
    if let Some(rest) = trimmed.strip_prefix("seat:") {
        return Ok(Principal::Seat {
            seat: crate::parse_seat_handle(rest)?,
        });
    }
    if let Some(rest) = trimmed.strip_prefix("worker:") {
        let (w, r) = rest.split_once('/').ok_or_else(|| {
            ApiError::Invalid(InvalidId {
                what: "principal".into(),
                reason: "expected worker:<wave>/<role>".into(),
            })
        })?;
        return Ok(Principal::Worker {
            wave: WaveSlug::parse(w)?,
            role: RoleName::parse(r)?,
        });
    }
    crate::parse_principal_ref(trimmed)
}

/// Parses an HTTP `{room}` segment or `?room=` parameter into a [`RoomRef`].
///
/// Accepts `#channel`, `#project/channel`, `@seat`, `@wave/role`, `proj:<project>/<channel>`,
/// `dm:<principal_a>,<principal_b>`, bare `<channel>`, or JSON [`RoomId`].
pub fn parse_http_room_ref(raw: &str) -> Result<RoomRef, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ApiError::Invalid(InvalidId {
            what: "room".into(),
            reason: "room identifier must not be empty".into(),
        }));
    }
    if trimmed.starts_with('{') {
        let id: RoomId = serde_json::from_str(trimmed).map_err(|e| {
            ApiError::Invalid(InvalidId {
                what: "room".into(),
                reason: format!("invalid RoomId JSON: {e}"),
            })
        })?;
        return Ok(RoomRef::Id { id });
    }
    if let Some(pair_raw) = trimmed.strip_prefix("dm:") {
        let (a_raw, b_raw) = pair_raw.split_once(',').ok_or_else(|| {
            ApiError::Invalid(InvalidId {
                what: "room".into(),
                reason: "expected dm:<principal_a>,<principal_b>".into(),
            })
        })?;
        let a = parse_http_principal(a_raw)?;
        let b = parse_http_principal(b_raw)?;
        let pair = rex_wave_api::room::PrincipalPair::new(a, b)?;
        return Ok(RoomRef::Id {
            id: RoomId::Direct { pair },
        });
    }
    if trimmed.starts_with('#') || trimmed.starts_with('@') {
        return crate::parse_room_ref(trimmed);
    }
    crate::parse_room_ref(&format!("#{trimmed}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_loopback_host_origin_sec_fetch_site_and_csrf_guards() {
        let mut hdrs = RequestHeaders {
            host: Some("127.0.0.1:7782".into()),
            ..RequestHeaders::default()
        };
        assert!(validate_security_headers(HttpMethod::Get, &hdrs).is_ok());

        assert_eq!(
            validate_security_headers(HttpMethod::Post, &hdrs)
                .unwrap_err()
                .status,
            "415 Unsupported Media Type"
        );

        hdrs.content_type = Some("application/json; charset=utf-8".into());
        assert!(validate_security_headers(HttpMethod::Post, &hdrs).is_ok());

        hdrs.content_type = None;
        hdrs.x_rex_wave = Some("1".into());
        assert!(validate_security_headers(HttpMethod::Patch, &hdrs).is_ok());

        hdrs.sec_fetch_site = Some("cross-site".into());
        assert_eq!(
            validate_security_headers(HttpMethod::Get, &hdrs)
                .unwrap_err()
                .status,
            "403 Forbidden"
        );

        hdrs.sec_fetch_site = Some("same-origin".into());
        assert!(validate_security_headers(HttpMethod::Get, &hdrs).is_ok());

        hdrs.sec_fetch_site = Some("none".into());
        assert!(validate_security_headers(HttpMethod::Get, &hdrs).is_ok());

        hdrs.duplicate_security_header = Some("Content-Type");
        assert_eq!(
            validate_security_headers(HttpMethod::Post, &hdrs)
                .unwrap_err()
                .status,
            "400 Bad Request"
        );
    }
}
