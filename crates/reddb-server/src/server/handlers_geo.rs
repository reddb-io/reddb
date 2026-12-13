use super::transport::{json_response, HttpResponse};
use crate::json::{from_slice as json_from_slice, Map, Value as JsonValue};

pub(crate) fn handle_geo_distance(body: Vec<u8>) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);
    let Some((lat1, lon1, lat2, lon2)) = extract_two_points(&body) else {
        return json_response(400, err_json("provide from.lat, from.lon, to.lat, to.lon"));
    };
    let method = body
        .as_object()
        .and_then(|o| o.get("method"))
        .and_then(JsonValue::as_str)
        .unwrap_or("haversine");
    let (km, m) = match method {
        "vincenty" => {
            let m = crate::geo::vincenty_m(lat1, lon1, lat2, lon2);
            (m / 1000.0, m)
        }
        _ => {
            let km = crate::geo::haversine_km(lat1, lon1, lat2, lon2);
            (km, km * 1000.0)
        }
    };
    json_response(
        200,
        crate::json!({ "ok": true, "distance_km": km, "distance_m": m, "method": method }),
    )
}

pub(crate) fn handle_geo_bearing(body: Vec<u8>) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);
    let Some((lat1, lon1, lat2, lon2)) = extract_two_points(&body) else {
        return json_response(400, err_json("provide from.lat, from.lon, to.lat, to.lon"));
    };
    json_response(
        200,
        crate::json!({
            "ok": true,
            "initial_bearing": crate::geo::bearing(lat1, lon1, lat2, lon2),
            "final_bearing": crate::geo::final_bearing(lat1, lon1, lat2, lon2),
        }),
    )
}

pub(crate) fn handle_geo_midpoint(body: Vec<u8>) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);
    let Some((lat1, lon1, lat2, lon2)) = extract_two_points(&body) else {
        return json_response(400, err_json("provide from.lat, from.lon, to.lat, to.lon"));
    };
    let (lat, lon) = crate::geo::midpoint(lat1, lon1, lat2, lon2);
    json_response(200, crate::json!({ "ok": true, "lat": lat, "lon": lon }))
}

pub(crate) fn handle_geo_destination(body: Vec<u8>) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);
    let Some(obj) = body.as_object() else {
        return json_response(400, err_json("provide lat, lon, bearing, distance_km"));
    };
    let (dest_lat, dest_lon) = crate::geo::destination(
        num_field(obj, "lat").unwrap_or(0.0),
        num_field(obj, "lon").unwrap_or(0.0),
        num_field(obj, "bearing").unwrap_or(0.0),
        num_field(obj, "distance_km").unwrap_or(0.0),
    );
    json_response(
        200,
        crate::json!({ "ok": true, "lat": dest_lat, "lon": dest_lon }),
    )
}

pub(crate) fn handle_geo_bounding_box(body: Vec<u8>) -> HttpResponse {
    let body: JsonValue = json_from_slice(&body).unwrap_or(JsonValue::Null);
    let Some(obj) = body.as_object() else {
        return json_response(400, err_json("provide lat, lon, radius_km"));
    };
    let (min_lat, min_lon, max_lat, max_lon) = crate::geo::bounding_box(
        num_field(obj, "lat").unwrap_or(0.0),
        num_field(obj, "lon").unwrap_or(0.0),
        num_field(obj, "radius_km").unwrap_or(1.0),
    );
    json_response(
        200,
        crate::json!({
            "ok": true,
            "min_lat": min_lat,
            "min_lon": min_lon,
            "max_lat": max_lat,
            "max_lon": max_lon,
        }),
    )
}

fn extract_two_points(body: &JsonValue) -> Option<(f64, f64, f64, f64)> {
    let obj = body.as_object()?;
    let from = obj.get("from")?.as_object()?;
    let to = obj.get("to")?.as_object()?;
    Some((
        num_field(from, "lat")?,
        num_field(from, "lon")?,
        num_field(to, "lat")?,
        num_field(to, "lon")?,
    ))
}

fn num_field(obj: &Map<String, JsonValue>, key: &str) -> Option<f64> {
    obj.get(key).and_then(|v| match v {
        JsonValue::Integer(n) => Some(*n as f64),
        JsonValue::Number(n) => Some(*n),
        _ => None,
    })
}

fn err_json(msg: &str) -> JsonValue {
    crate::json!({ "ok": false, "error": msg })
}
