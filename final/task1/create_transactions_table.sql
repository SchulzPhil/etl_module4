CREATE TABLE transactions (
    msno Utf8,
    payment_method_id Uint32,
    payment_plan_days Uint32,
    plan_list_price Uint32,
    actual_amount_paid Uint32,
    is_auto_renew Uint32,
    transaction_date Uint32,
    membership_expire_date Unit32,
    is_cancel Uint32,

    PRIMARY KEY (msno, transaction_date)
);