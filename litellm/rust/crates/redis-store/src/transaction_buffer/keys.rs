#[derive(Clone, Copy, strum::IntoStaticStr)]
pub enum Queue {
    #[strum(serialize = "litellm_spend_logs_buffer")]
    SpendLogs,
    #[strum(serialize = "litellm_spend_update_buffer")]
    Balances,
    #[strum(serialize = "litellm_daily_spend_update_buffer")]
    DailyUser,
    #[strum(serialize = "litellm_daily_team_spend_update_buffer")]
    DailyTeam,
    #[strum(serialize = "litellm_daily_org_spend_update_buffer")]
    DailyOrg,
    #[strum(serialize = "litellm_daily_end_user_spend_update_buffer")]
    DailyEndUser,
    #[strum(serialize = "litellm_daily_tag_spend_update_buffer")]
    DailyTag,
    #[strum(serialize = "litellm_gateway_requests_buffer_v2")]
    GatewayRequests,
    #[strum(serialize = "litellm_request_errors_buffer")]
    RequestErrors,
}
