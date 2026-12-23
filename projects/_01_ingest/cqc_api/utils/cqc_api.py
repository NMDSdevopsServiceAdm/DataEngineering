import os
from typing import Any, Generator, List

import polars as pl
import requests
from ratelimit import limits, sleep_and_retry
from requests.adapters import HTTPAdapter
from requests.exceptions import RetryError
from urllib3.util.retry import Retry

CQC_API_VERSION = "v1"
RATE_LIMIT = 2000
ONE_MINUTE = 60
DEFAULT_PAGE_SIZE = 500
CQC_API_BASE_URL = "https://api.service.cqc.org.uk"
USER_AGENT = "SkillsForCare"

days_to_rollback_start_timestamp = 30


class NoProviderOrLocationException(Exception):
    pass


def build_retry_strategy(budget_seconds: int) -> Retry:
    """Builds a retry strategy whose total backoff covers the budget.

    Uses the fewest retries whose sleeps sum to at least the budget: none before
    the first retry, then `min(backoff_max, backoff_factor * 2 ** (retry - 1))`.
    `Retry-After` headers are ignored so the budget holds. Request time is not
    counted.

    Args:
        budget_seconds (int): Minimum total seconds to sleep between retries.

    Returns:
        Retry: Retry strategy for 429, 500, 502, 503 and 504 responses.
    """
    backoff_factor = 5
    backoff_max = 120

    retries = 0
    total_sleep = 0.0
    while total_sleep < budget_seconds:
        retries += 1
        if retries > 1:
            total_sleep += min(backoff_max, backoff_factor * 2 ** (retries - 1))

    return Retry(
        total=retries,
        backoff_factor=backoff_factor,
        backoff_max=backoff_max,
        status_forcelist=[429, 500, 502, 503, 504],
        respect_retry_after_header=False,
    )


def get_retry_budget_seconds() -> int:
    """Reads the retry budget from `CQC_API_RETRY_BUDGET_SECONDS`, set by Terraform.

    Terraform sets it per workspace so `main` rides out a CQC outage while branch
    workspaces fail within minutes.

    Returns:
        int: Seconds to keep retrying a failing CQC API request.

    Raises:
        ValueError: If the variable is unset or not an integer from 1 to 86400.
    """
    max_budget_seconds = 86400
    value = os.environ.get("CQC_API_RETRY_BUDGET_SECONDS")
    try:
        budget_seconds = int(value)
    except (TypeError, ValueError):
        budget_seconds = 0
    if not 1 <= budget_seconds <= max_budget_seconds:
        raise ValueError(
            "CQC_API_RETRY_BUDGET_SECONDS must be an integer between 1 and "
            f"{max_budget_seconds}, got {value!r}"
        )
    return budget_seconds


RETRY_STRATEGY = build_retry_strategy(get_retry_budget_seconds())
CQC_ADAPTER = HTTPAdapter(max_retries=RETRY_STRATEGY)


@sleep_and_retry
@limits(calls=RATE_LIMIT, period=ONE_MINUTE)
def call_api(
    url: str,
    id: str | None = None,
    query_params: dict | None = None,
    headers_dict: dict | None = None,
) -> dict:
    """Calls an API and returns the json response.

    Args:
        url (str): The api url.
        id (str | None): The id to request data for.
        query_params (dict | None): The parameters to pass to the api.
        headers_dict (dict | None): Headers to pass to the api.

    Returns:
        dict: The json response.

    Raises:
        NoProviderOrLocationException: If the api returns 404.
        Exception: If retries are exhausted or the api returns an unexpected code.
    """
    with requests.Session() as session:
        try:
            session.mount(CQC_API_BASE_URL, CQC_ADAPTER)
            if id:
                full_url = url + id
            else:
                full_url = url
            response = session.get(full_url, params=query_params, headers=headers_dict)
        except RetryError as e:
            raise Exception(f"CQC API retries exhausted: {e}") from e

    if (response.status_code == 403) & (headers_dict is None):
        raise Exception(
            "API response: {}, ensure you have set a User-Agent header".format(
                response.status_code
            )
        )
    if response.status_code == 404:
        raise NoProviderOrLocationException(
            f"API response: {response.status_code} - {response.json().get('message')}"
        )

    if (response.status_code == 400) and (id is not None) and (id != id.upper()):
        try:
            if id:
                full_url = url + id.upper()
            else:
                full_url = url
            response = session.get(full_url, params=query_params, headers=headers_dict)
        except RetryError as e:
            raise Exception(f"CQC API retries exhausted: {e}") from e

    if response.status_code != 200:
        raise Exception(
            "API response: {} - {}".format(response.status_code, response.text)
        )

    return response.json()


def get_page_objects(
    url,
    page_number,
    object_type,
    object_identifier,
    cqc_api_primary_key,
    per_page=DEFAULT_PAGE_SIZE,
) -> List[dict]:
    page_objects = []
    response_body = call_api(
        url,
        query_params={"page": page_number, "perPage": per_page},
        headers_dict={
            "User-Agent": USER_AGENT,
            "Ocp-Apim-Subscription-Key": cqc_api_primary_key,
        },
    )

    for resource in response_body[object_type]:
        returned_object = get_object(
            resource[object_identifier], object_type, cqc_api_primary_key
        )
        page_objects.append(returned_object)

    return page_objects


def get_object(id: str, object_type: str, cqc_api_primary_key: str) -> dict:
    """
    Calls the API for a given object.

    Constructs the correct URL and API call for a given provider or
    location id.

    Args:
        id(str): provider or location id to request data on
        object_type(str): whether the object is a provider or location
        cqc_api_primary_key(str): key required to access API

    Returns:
        dict: a python dictionary contianing the json response from the API
    """
    url = f"{CQC_API_BASE_URL}/public/{CQC_API_VERSION}/{object_type}/"
    response = call_api(
        url,
        id=id,
        query_params=None,
        headers_dict={
            "User-Agent": USER_AGENT,
            "Ocp-Apim-Subscription-Key": cqc_api_primary_key,
        },
    )
    return response


def get_updated_objects(
    object_type: str,
    organisation_type: str,
    cqc_api_primary_key: str,
    start_timestamp: str,
    end_timestamp: str,
    per_page: int = DEFAULT_PAGE_SIZE,
) -> Generator[dict, None, None]:
    """Gets all objects of a given type that have been updated within a specified timeframe.

    Args:
        object_type (str): the type of object to retrive: one of 'providers', 'locations'
        organisation_type (str): the URL organisationType key for the object, e.g. 'provider' or 'location'
        cqc_api_primary_key (str): the CQC API key
        start_timestamp (str): the start datetime for the timeframe in ISO 8601 format (e.g. '2023-01-01T00:00:00Z')
        end_timestamp (str): the end datetime for the timeframe in ISO 8601 format (e.g. '2023-01-02T00:00:00Z')
        per_page (int): the number of organisation objects to fetch per page, defaults to `DEFAULT_PAGE_SIZE`

    Yields:
        dict: all of the objects of the specified type which contain updated data for the specified timeframe.
    """
    page_number = 1
    while True:
        total_pages = -1
        changes_by_page = get_changes_within_timeframe(
            organisation_type=organisation_type,
            cqc_api_primary_key=cqc_api_primary_key,
            start_timestamp=start_timestamp,
            end_timestamp=end_timestamp,
            page_number=page_number,
            per_page=per_page,
        )
        print(f"Changes for page {page_number}: {changes_by_page}")

        # Get total pages from first query
        if total_pages == -1:
            total_pages = changes_by_page["totalPages"]
            print(f"Total pages to search for changes: {total_pages}")

        if total_pages == 0:
            print(
                f"No {organisation_type}s updated between {start_timestamp} and {end_timestamp}"
            )
            return

        for id in changes_by_page["changes"]:
            try:
                # return each object within a generator
                yield get_object(id, object_type, cqc_api_primary_key)
            except NoProviderOrLocationException as err:
                # CQC API changes URL returns unfetchable IDs
                print(f"{err}: {id}")

        if changes_by_page["page"] == total_pages:
            print("Completed final page of changes.")
            break

        print(f"Querying page {page_number + 1} of {total_pages}.")
        page_number += 1


def get_changes_within_timeframe(
    organisation_type: str,
    cqc_api_primary_key: str,
    start_timestamp: str,
    end_timestamp: str,
    page_number: int,
    per_page: int,
) -> dict:
    """Gets changes within a specified timeframe for a given object type.

    Args:
        organisation_type (str): the type of object to retrive: one of 'provider', 'location'
        cqc_api_primary_key (str): the CQC API key
        start_timestamp (str): _start date for the timeframe in ISO 8601 format (e.g. '2023-01-01T00:00:00Z')
        end_timestamp (str): _end date for the timeframe in ISO 8601 format (e.g. '2023-01-02T00:00:00Z')
        page_number (int): the page number to fetch from the API
        per_page (int, optional): the page number from CQC's full page list. Defaults to DEFAULT_PAGE_SIZE.

    Returns:
        dict: the repsonse from the CQC changes API, containing a list of changes and pagination information.
    """

    url = f"{CQC_API_BASE_URL}/public/{CQC_API_VERSION}/changes/{organisation_type}"

    response = call_api(
        url,
        query_params={
            "startTimestamp": start_timestamp,
            "endTimestamp": end_timestamp,
            "page": page_number,
            "perPage": per_page,
        },
        headers_dict={
            "User-Agent": USER_AGENT,
            "Ocp-Apim-Subscription-Key": cqc_api_primary_key,
        },
    )
    return response


def normalise_nested_value(
    value: Any,
    dtype: pl.DataType,
    path: str = "",
    extra_fields: dict[str, Any] | None = None,
) -> Any:
    """
    Recursively reshape a value to the schema's struct fields, in schema order.

    Missing struct fields become None and extra fields are dropped. Nested nulls
    and values that don't match the dtype are returned unchanged, so no data is
    invented.

    Args:
        value (Any): Raw API value.
        dtype (pl.DataType): Polars dtype the value should match.
        path (str): Dotted path of the value, used to name dropped fields.
        extra_fields (dict[str, Any] | None): If given, collects the first sample
            value of each dropped field, keyed by dotted path.

    Returns:
        Any: Value with every nested struct matching the schema's fields.
    """
    if isinstance(dtype, pl.Struct) and isinstance(value, dict):
        schema_fields = {field.name for field in dtype.fields}
        if extra_fields is not None:
            for name in value.keys() - schema_fields:
                extra_fields.setdefault(f"{path}.{name}", value[name])
        return {
            field.name: normalise_nested_value(
                value.get(field.name), field.dtype, f"{path}.{field.name}", extra_fields
            )
            for field in dtype.fields
        }
    if isinstance(dtype, pl.List) and isinstance(value, list):
        return [
            normalise_nested_value(item, dtype.inner, path, extra_fields)
            for item in value
        ]
    return value


def normalise_structs(
    record: dict, schema: dict, extra_fields: dict[str, Any] | None = None
) -> dict:
    """
    Normalises only the columns defined in schema, leaving all other columns untouched.

    - Struct columns: reshaped recursively to schema fields, in schema order, with
      missing fields -> None. A missing or invalid struct becomes Nones.
    - List[Struct] columns: items are normalised the same way. A missing list
      becomes [] and an invalid item becomes a struct of Nones.
    - List columns: ensure value is a list.
    - Scalar columns: pass through (None if missing).
    - Extra columns not in schema: preserved as-is.

    Args:
        record (dict): Single raw API record.
        schema (dict): Column name → Polars dtype (only known columns).
        extra_fields (dict[str, Any] | None): If given, collects a sample value of
            each nested field dropped for not being in the schema, keyed by dotted path.

    Returns:
        dict: Record with schema columns normalised; extra columns untouched.
    """
    record = record or {}
    fixed = dict(record)  # preserve all columns including unknowns

    for col, dtype in schema.items():
        value = fixed.get(col)

        if isinstance(dtype, pl.Struct):
            value = value if isinstance(value, dict) else {}
        elif isinstance(dtype, pl.List):
            value = value if isinstance(value, list) else []
            if isinstance(dtype.inner, pl.Struct):
                value = [item if isinstance(item, dict) else {} for item in value]

        fixed[col] = normalise_nested_value(value, dtype, col, extra_fields)

    return fixed


def build_dataframe_from_api(
    api_generator: Generator[dict, None, None],
    schema: dict,
) -> pl.DataFrame:
    """
    Consumes an API generator, normalises known schema columns on every row,
    and returns a Polars DataFrame.

    Strategy:
      1. Collect ALL rows first (normalised), so Polars never has to infer
         struct shapes mid-stream from inconsistent rows.
      2. Build the DataFrame from the full list, passing the known schema
         explicitly so Polars uses it for those columns.
      3. Extra API columns (not in schema) are carried through as-is and
         Polars infers their types from the full dataset — which is safe
         because we have all rows before constructing.

    New/unexpected columns, and nested fields dropped for not being in the schema,
    are logged once with a sample value.

    Args:
        api_generator (Generator[dict, None, None]): A generator yielding raw
            API rows as dictionaries.
        schema (dict): Polars schema mapping column names to data types.

    Returns:
        pl.DataFrame: Newly constructed DataFrame with new raw data
    """
    known_cols = set(schema.keys())
    new_cols_seen: set[str] = set()
    dropped_nested_fields: dict[str, Any] = {}
    rows: list[dict] = []

    for row in api_generator:
        # Detect and log any columns not in our schema
        extra = set(row.keys()) - known_cols - new_cols_seen
        if extra:
            new_cols_seen.update(extra)
            for col in sorted(extra):
                sample = row[col]
                print(
                    f"[schema drift] New column '{col}' | sample: {repr(sample)[:120]}"
                )

        rows.append(normalise_structs(row, schema, dropped_nested_fields))

    for path, sample in sorted(dropped_nested_fields.items()):
        print(
            f"[schema drift] Nested field '{path}' not in schema, dropped | sample: {repr(sample)[:120]}"
        )

    if not rows:
        # Return an empty DataFrame with the correct schema for known columns
        return pl.DataFrame(schema=schema)

    return pl.DataFrame(rows, infer_schema_length=len(rows))
