"""Tests for the Netz NÖ API client."""

from __future__ import annotations

import asyncio
import logging
from datetime import date
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from custom_components.netz_noe_smartmeter.api import (
    NetzNoeApi,
    NetzNoeApiError,
    NetzNoeAuthError,
    NetzNoeLoginError,
    NetzNoeMaintenanceError,
    NetzNoeRateLimitError,
    describe_response,
)

from .conftest import MOCK_METER_ID

_URL = URL(f"https://smartmeter.netz-noe.at/orchestration/ConsumptionRecord/Day?meterId={MOCK_METER_ID}&day=2025-01-15")
_REQUEST_INFO = aiohttp.RequestInfo(_URL, "GET", CIMultiDictProxy(CIMultiDict()), _URL)


def _mock_response(status: int = 200, json_data: object | None = None, text: str = "") -> AsyncMock:
    """Create a mock aiohttp response that arrives on the next event loop iteration."""
    resp = AsyncMock()
    resp.status = status
    resp.json = AsyncMock(return_value=json_data)
    resp.text = AsyncMock(return_value=text)

    async def _arrive() -> AsyncMock:
        await asyncio.sleep(0)  # parallel requests all go out before the first answer comes back
        return resp

    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(side_effect=_arrive)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return ctx


@pytest.fixture
def mock_session() -> MagicMock:
    """Return a mocked aiohttp.ClientSession that accepts the login."""
    session = MagicMock(spec=aiohttp.ClientSession)
    session.post = MagicMock(return_value=_mock_response(200))
    return session


@pytest.fixture
def api(mock_session: MagicMock) -> NetzNoeApi:
    """Return an API client on the mocked session."""
    return NetzNoeApi(mock_session, "user", "pass")


class TestAuthenticate:
    """Tests for authenticate method."""

    async def test_successful_login(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test successful authentication sends the credentials."""
        await api.authenticate()

        assert mock_session.post.call_args.kwargs["json"] == {"user": "user", "pwd": "pass"}

    async def test_invalid_credentials(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test 401 raises NetzNoeAuthError."""
        mock_session.post = MagicMock(return_value=_mock_response(401))

        with pytest.raises(NetzNoeAuthError, match="Invalid username or password"):
            await api.authenticate()

    async def test_server_error(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test non-200/401 raises NetzNoeLoginError without the body, which can contain account details."""
        mock_session.post = MagicMock(return_value=_mock_response(500, text="user@example.com locked"))

        with pytest.raises(NetzNoeLoginError, match="Login failed with status 500") as exc_info:
            await api.authenticate()
        assert "user@example.com" not in str(exc_info.value)

    async def test_maintenance(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test status 999 raises NetzNoeMaintenanceError."""
        mock_session.post = MagicMock(return_value=_mock_response(999))

        with pytest.raises(NetzNoeMaintenanceError, match="under maintenance"):
            await api.authenticate()

    @pytest.mark.parametrize("error", [aiohttp.ClientError("timeout"), TimeoutError()])
    async def test_connection_error(self, mock_session: MagicMock, api: NetzNoeApi, error: Exception) -> None:
        """Test a connection error and a portal that never answers raise NetzNoeLoginError."""
        mock_session.post = MagicMock(side_effect=error)

        with pytest.raises(NetzNoeLoginError, match="Connection error during login"):
            await api.authenticate()


class TestLogout:
    """Tests for logout method."""

    async def test_logout(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test logout calls the logout endpoint."""
        mock_session.get = MagicMock(return_value=_mock_response(200))

        await api.logout()

        mock_session.get.assert_called_once()

    @pytest.mark.parametrize("error", [aiohttp.ClientError(), TimeoutError()])
    async def test_logout_handles_error(self, mock_session: MagicMock, api: NetzNoeApi, error: Exception) -> None:
        """Test logout doesn't raise on connection error."""
        mock_session.get = MagicMock(side_effect=error)

        await api.logout()  # Should not raise


class TestSession:
    """Tests for the session handling around requests."""

    async def test_logs_in_once_before_first_request(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test the first request logs in and later requests reuse the session."""
        mock_session.get = MagicMock(return_value=_mock_response(200, {"meteredValues": []}))

        await api.get_day("m", date(2025, 1, 15))
        await api.get_day("m", date(2025, 1, 16))

        assert mock_session.post.call_count == 1

    async def test_expired_session_logs_in_again_and_retries(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test a 401 logs in again and repeats the request."""
        day_data = {"meteredValues": [0.1]}
        mock_session.get = MagicMock(side_effect=[_mock_response(401), _mock_response(200, day_data)])

        result = await api.get_day("m", date(2025, 1, 15))

        assert result == day_data
        assert mock_session.post.call_count == 2
        assert mock_session.get.call_count == 2

    async def test_rejected_credentials_on_new_login_raise_auth_error(
        self, mock_session: MagicMock, api: NetzNoeApi
    ) -> None:
        """Test changed credentials surface as NetzNoeAuthError when the session expires."""
        mock_session.post = MagicMock(side_effect=[_mock_response(200), _mock_response(401)])
        mock_session.get = MagicMock(return_value=_mock_response(401))

        with pytest.raises(NetzNoeAuthError):
            await api.get_day("m", date(2025, 1, 15))

    async def test_401_right_after_login_is_not_an_auth_error(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test a 401 after a fresh login raises NetzNoeApiError, so it does not start reauth."""
        mock_session.get = MagicMock(return_value=_mock_response(401))

        with pytest.raises(NetzNoeApiError, match="Session rejected right after login") as exc_info:
            await api.get_day("m", date(2025, 1, 15))

        assert not isinstance(exc_info.value, NetzNoeAuthError)
        assert mock_session.post.call_count == 2

    async def test_parallel_requests_share_logins(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test parallel requests share the first login and the new login after the session expired."""
        responses = [_mock_response(status, {"meteredValues": []}) for status in (401, 401, 401, 200, 200, 200)]
        mock_session.get = MagicMock(side_effect=responses)

        _ = await asyncio.gather(*(api.get_day("m", date(2025, 1, 15)) for _ in range(3)))

        assert mock_session.post.call_count == 2
        assert mock_session.get.call_count == 6

    async def test_parallel_requests_share_a_rejected_login(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test requests waiting for a rejected login get its error instead of sending the credentials again."""
        mock_session.post = MagicMock(side_effect=[_mock_response(200), _mock_response(401)])
        mock_session.get = MagicMock(return_value=_mock_response(401))

        results = await asyncio.gather(
            *(api.get_day("m", date(2025, 1, 15)) for _ in range(3)),
            return_exceptions=True,
        )

        assert all(isinstance(result, NetzNoeAuthError) for result in results)
        assert mock_session.post.call_count == 2
        assert mock_session.get.call_count == 3

    async def test_cancelled_login_is_repeated_by_a_waiting_request(
        self, mock_session: MagicMock, api: NetzNoeApi
    ) -> None:
        """Test a request waiting for a login that gets cancelled logs in itself instead of going on without."""
        login_started = asyncio.Event()

        async def never_answers(*_: object) -> None:
            login_started.set()
            await asyncio.Event().wait()

        hanging = MagicMock()
        hanging.__aenter__ = never_answers
        mock_session.post = MagicMock(side_effect=[hanging, _mock_response(200)])
        mock_session.get = MagicMock(return_value=_mock_response(200, {"meteredValues": []}))

        cancelled = asyncio.create_task(api.get_day("m", date(2025, 1, 15)))
        await login_started.wait()
        waiting = asyncio.create_task(api.get_day("m", date(2025, 1, 15)))
        await asyncio.sleep(0)
        _ = cancelled.cancel()

        _ = await waiting
        assert cancelled.cancelled()
        assert mock_session.post.call_count == 2
        assert mock_session.get.call_count == 1

    async def test_failed_login_is_repeated_before_the_next_request(
        self, mock_session: MagicMock, api: NetzNoeApi
    ) -> None:
        """Test a failed login stops the request and the next request logs in first."""
        mock_session.post = MagicMock(side_effect=[aiohttp.ClientError("timeout"), _mock_response(200)])
        mock_session.get = MagicMock(return_value=_mock_response(200, {"meteredValues": []}))

        with pytest.raises(NetzNoeLoginError):
            await api.get_day("m", date(2025, 1, 15))
        mock_session.get.assert_not_called()

        await api.get_day("m", date(2025, 1, 15))

        assert mock_session.post.call_count == 2
        assert mock_session.get.call_count == 1


class TestGetDay:
    """Tests for get_day method."""

    async def test_unwraps_list_response(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test that list responses are unwrapped."""
        day_data = {"meteredValues": [0.1, 0.2]}
        mock_session.get = MagicMock(return_value=_mock_response(200, [day_data]))

        result = await api.get_day("meter1", date(2025, 1, 15))

        assert result == day_data

    async def test_dict_response_passthrough(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test that dict responses pass through directly."""
        day_data = {"meteredValues": [0.1]}
        mock_session.get = MagicMock(return_value=_mock_response(200, day_data))

        result = await api.get_day("meter1", date(2025, 1, 15))

        assert result == day_data

    async def test_unexpected_format_raises(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test that unexpected response format raises."""
        mock_session.get = MagicMock(return_value=_mock_response(200, "not a dict"))

        with pytest.raises(NetzNoeApiError, match="Unexpected response format"):
            await api.get_day("meter1", date(2025, 1, 15))


class TestGetRaw:
    """Tests for get_raw method."""

    async def test_unwraps_nested_list(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test nested list [[records]] is unwrapped."""
        records = [{"MeasuredValue": 0.1}]
        mock_session.get = MagicMock(return_value=_mock_response(200, [records]))

        result = await api.get_raw("meter1", date(2025, 1, 1), date(2025, 1, 2))

        assert result == records

    async def test_flat_list_passthrough(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test flat list passes through."""
        records = [{"MeasuredValue": 0.1}]
        mock_session.get = MagicMock(return_value=_mock_response(200, records))

        result = await api.get_raw("meter1", date(2025, 1, 1), date(2025, 1, 2))

        assert result == records

    async def test_non_list_returns_empty(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test non-list response returns empty list."""
        mock_session.get = MagicMock(return_value=_mock_response(200, "not a list"))

        result = await api.get_raw("meter1", date(2025, 1, 1), date(2025, 1, 2))

        assert result == []

    async def test_records_the_structure(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test the Raw structure is kept for diagnostics: each list of records with its fields as columns, no IDs."""
        records = [
            {"MeasuredValue": 0.1, "PeakDemand": 0.4, "Endtime": "2025-01-01T00:15:00", "EC_ID": "AT00X"},
            {"MeasuredValue": 0.2, "PeakDemand": None, "Endtime": "2025-01-01T00:30:00", "EC_ID": None},
        ]
        mock_session.get = MagicMock(return_value=_mock_response(200, [records, records[:1]]))

        _ = await api.get_raw("meter1", date(2025, 1, 1), date(2025, 1, 2))

        assert api.response_shapes == {
            "ConsumptionRecord/Raw": [
                {
                    "EC_ID": "2 values, 1 set",
                    "Endtime": "2 values, 2 set",
                    "MeasuredValue": "2 values, 2 set, min 0.100, max 0.200, sum 0.300",
                    "PeakDemand": "2 values, 1 set, min 0.400, max 0.400, sum 0.400",
                },
                {
                    "EC_ID": "1 values, 1 set",
                    "Endtime": "1 values, 1 set",
                    "MeasuredValue": "1 values, 1 set, min 0.100, max 0.100, sum 0.100",
                    "PeakDemand": "1 values, 1 set, min 0.400, max 0.400, sum 0.400",
                },
            ]
        }

    async def test_records_no_structure_when_told(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test requests outside the poll, like the backfill's, leave the recorded structure alone."""
        mock_session.get = MagicMock(return_value=_mock_response(200, [[{"MeasuredValue": 0.1}]]))

        _ = await api.get_raw("meter1", date(2025, 1, 1), date(2025, 1, 2), record_shape=False)

        assert api.response_shapes == {}


class TestGetWeekAndYear:
    """Tests for get_week and get_year methods."""

    async def test_get_week_unwraps(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test get_week unwraps list response."""
        week_data = {"meteredValues": [1.0]}
        mock_session.get = MagicMock(return_value=_mock_response(200, [week_data]))

        result = await api.get_week("m", date(2025, 1, 13), date(2025, 1, 20))

        assert result == week_data

    async def test_get_year_unwraps(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test get_year unwraps list response."""
        year_data = {"values": [10.0] * 12}
        mock_session.get = MagicMock(return_value=_mock_response(200, [year_data]))

        result = await api.get_year("m", 2025)

        assert result == year_data

    async def test_get_week_picks_total_of_energy_communities(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test get_week returns the ec_id null total when the meter is in energy communities."""
        community = {"ec_id": "EC-1", "meteredValues": [0.5], "selfCoverageValues": [0.5]}
        total = {"ec_id": None, "meteredValues": [1.0], "selfCoverageValues": [0.5]}
        mock_session.get = MagicMock(return_value=_mock_response(200, [community, total]))

        result = await api.get_week("m", date(2025, 1, 13), date(2025, 1, 20))

        assert result == total

    async def test_get_year_falls_back_to_first_entry(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test get_year returns the first entry when none is marked as the total."""
        first = {"ec_id": "EC-1", "values": [1.0] * 12}
        second = {"ec_id": "EC-2", "values": [2.0] * 12}
        mock_session.get = MagicMock(return_value=_mock_response(200, ["noise", first, second]))

        result = await api.get_year("m", 2025)

        assert result == first

    async def test_get_year_unexpected_format(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test get_year raises on unexpected format."""
        mock_session.get = MagicMock(return_value=_mock_response(200, 42))

        with pytest.raises(NetzNoeApiError, match="Unexpected response format"):
            await api.get_year("m", 2025)

    async def test_get_week_unexpected_format(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test get_week raises on unexpected format."""
        mock_session.get = MagicMock(return_value=_mock_response(200, "not a dict"))

        with pytest.raises(NetzNoeApiError, match="Unexpected response format"):
            await api.get_week("m", date(2025, 1, 13), date(2025, 1, 20))


_EEG_WEEK_RESPONSE = [
    {
        "MeterID": MOCK_METER_ID,
        "ec_id": None,
        "Consumption": True,
        "meteredValues": [36.828, 26.577, None],
        "selfCoverageValues": [0.095, 0.096, None],
    },
    {"MeterID": MOCK_METER_ID, "ec_id": "EC-1", "selfCoverageValues": [0.095, 0.096, None]},
]


class TestResponseShapes:
    """Tests for recording the structure of portal responses for diagnostics."""

    def test_describe_keeps_structure_and_drops_identifiers(self) -> None:
        """Test the structure keeps keys, entries and reading statistics but no identifiers."""
        assert describe_response(_EEG_WEEK_RESPONSE) == [
            {
                "MeterID": "str",
                "ec_id": None,
                "Consumption": "bool",
                "meteredValues": "3 values, 2 set, min 26.577, max 36.828, sum 63.405",
                "selfCoverageValues": "3 values, 2 set, min 0.095, max 0.096, sum 0.191",
            },
            {
                "MeterID": "str",
                "ec_id": "str",
                "selfCoverageValues": "3 values, 2 set, min 0.095, max 0.096, sum 0.191",
            },
        ]
        assert describe_response({"peakDemandTimes": ["2026-11-14T00:15:00", None], "values": []}) == {
            "peakDemandTimes": "2 values, 1 set",
            "values": "0 values, 0 set",
        }

    async def test_records_each_endpoint(
        self, mock_session: MagicMock, api: NetzNoeApi, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Test the client keeps the newest structure per endpoint and logs it without the meter id."""
        mock_session.get = MagicMock(return_value=_mock_response(200, _EEG_WEEK_RESPONSE))

        with caplog.at_level(logging.DEBUG, logger="custom_components.netz_noe_smartmeter.api"):
            _ = await api.get_day(MOCK_METER_ID, date(2026, 11, 14))
            _ = await api.get_week(MOCK_METER_ID, date(2026, 11, 9), date(2026, 11, 16))
            _ = await api.get_year(MOCK_METER_ID, 2026)
            _ = await api.get_year(MOCK_METER_ID, 2015, record_shape=False)

        assert set(api.response_shapes) == {
            "ConsumptionRecord/Day",
            "ConsumptionRecord/Week",
            "ConsumptionRecord/Year",
        }
        assert caplog.text.count("Response structure of ConsumptionRecord/Year") == 1
        assert api.response_shapes["ConsumptionRecord/Week"] == describe_response(_EEG_WEEK_RESPONSE)
        assert "Response structure of ConsumptionRecord/Week" in caplog.text
        assert MOCK_METER_ID not in caplog.text
        assert MOCK_METER_ID not in str(api.response_shapes)


class TestGetErrorPaths:
    """Tests for _get method error paths."""

    async def test_non_200_leaves_out_body(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test the error message has the status but not the body, which can echo the meter id."""
        mock_session.get = MagicMock(return_value=_mock_response(500, text=f"Invalid meterId {MOCK_METER_ID}"))

        with pytest.raises(NetzNoeApiError, match="API error 500") as exc_info:
            await api.get_day(MOCK_METER_ID, date(2025, 1, 15))
        assert MOCK_METER_ID not in str(exc_info.value)

    async def test_connection_error_wraps(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test connection error wraps in NetzNoeApiError."""
        mock_session.get = MagicMock(side_effect=aiohttp.ClientError("connect timeout"))

        with pytest.raises(NetzNoeApiError, match="Connection error"):
            await api.get_day("m", date(2025, 1, 15))

    @pytest.mark.parametrize(
        ("error", "message"),
        [
            pytest.param(
                aiohttp.ContentTypeError(
                    _REQUEST_INFO, (), status=200, message="Attempt to decode JSON with unexpected mimetype: text/html"
                ),
                "ContentTypeError 200: Attempt to decode JSON with unexpected mimetype: text/html",
                id="html_instead_of_json",
            ),
            pytest.param(
                aiohttp.ConnectionTimeoutError(f"Connection timeout to host {_URL}"),
                "ConnectionTimeoutError",
                id="connection_timeout",
            ),
            pytest.param(TimeoutError(), "TimeoutError", id="no_answer_within_the_total_timeout"),
            pytest.param(
                aiohttp.ClientConnectorError(
                    MagicMock(host="smartmeter.netz-noe.at", port=443, ssl=True), OSError(111, "Connection refused")
                ),
                "ClientConnectorError: Connection refused",
                id="connection_refused",
            ),
        ],
    )
    async def test_connection_error_leaves_out_the_url(
        self, mock_session: MagicMock, api: NetzNoeApi, error: Exception, message: str
    ) -> None:
        """Test a connection error says what went wrong without the URL, whose query has the meter id."""
        mock_session.get = MagicMock(side_effect=error)

        with pytest.raises(NetzNoeApiError) as exc_info:
            await api.get_day(MOCK_METER_ID, date(2025, 1, 15))
        assert str(exc_info.value) == f"Connection error for ConsumptionRecord/Day: {message}"

    async def test_429_raises_rate_limit_error(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test 429 response raises NetzNoeRateLimitError."""
        mock_session.get = MagicMock(return_value=_mock_response(429))

        with pytest.raises(NetzNoeRateLimitError, match="rate limit"):
            await api.get_day("m", date(2025, 1, 15))

    async def test_999_raises_maintenance_error(self, mock_session: MagicMock, api: NetzNoeApi) -> None:
        """Test 999 response raises NetzNoeMaintenanceError."""
        mock_session.get = MagicMock(return_value=_mock_response(999))

        with pytest.raises(NetzNoeMaintenanceError, match="under maintenance"):
            await api.get_day("m", date(2025, 1, 15))

    async def test_rate_limit_error_is_api_error_subclass(self) -> None:
        """Test NetzNoeRateLimitError is a subclass of NetzNoeApiError."""
        assert issubclass(NetzNoeRateLimitError, NetzNoeApiError)
