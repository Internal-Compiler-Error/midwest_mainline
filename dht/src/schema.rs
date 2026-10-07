// @generated automatically by Diesel CLI.

diesel::table! {
    item (target) {
        target -> Binary,
        value -> Binary,
        key -> Nullable<Binary>,
        salt -> Nullable<Binary>,
        seq -> Nullable<BigInt>,
        sig -> Nullable<Binary>,
        last_put -> BigInt,
        host -> Nullable<Text>,
    }
}

diesel::table! {
    misc (key) {
        key -> Text,
        value -> Text,
    }
}

diesel::table! {
    node (family, id) {
        id -> Binary,
        family -> Integer,
        bucket -> Integer,
        last_contacted -> BigInt,
        ip_addr -> Text,
        ip_group -> Nullable<Text>,
        port -> Integer,
        failed_requests -> Integer,
        removed -> Bool,
        added -> BigInt,
        bep42 -> Nullable<Bool>,
    }
}

diesel::table! {
    peer (ip_addr, port, swarm) {
        ip_addr -> Text,
        port -> Integer,
        last_announced -> BigInt,
        swarm -> Binary,
        first_announced -> BigInt,
        seed -> Bool,
        host -> Nullable<Text>,
    }
}

diesel::table! {
    sampled_infohash (info_hash) {
        info_hash -> Binary,
        first_sampled -> BigInt,
        last_sampled -> BigInt,
        times_sampled -> Integer,
    }
}

diesel::table! {
    swarm (info_hash) {
        info_hash -> Binary,
        last_announced -> BigInt,
    }
}

diesel::joinable!(peer -> swarm (swarm));

diesel::allow_tables_to_appear_in_same_query!(item, misc, node, peer, sampled_infohash, swarm,);
