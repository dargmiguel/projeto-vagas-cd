"""Shared raw job schema written by every source collector."""

import polars as pl

BRONZE_SCHEMA = {
    "id": pl.String,
    "companyId": pl.Int64,
    "name": pl.String,
    "description": pl.String,
    "careerPageId": pl.Int64,
    "careerPageName": pl.String,
    "careerPageLogo": pl.String,
    "careerPageUrl": pl.String,
    "type": pl.String,
    "publishedDate": pl.String,
    "applicationDeadline": pl.String,
    "isRemoteWork": pl.Boolean,
    "city": pl.String,
    "state": pl.String,
    "country": pl.String,
    "jobUrl": pl.String,
    "badges": pl.List(pl.String),
    "workplaceType": pl.String,
    "disabilities": pl.Boolean,
    "_horario_ingestao": pl.Datetime,
    "_source": pl.String,
    "_offset": pl.Int64,
    "_modo": pl.String,
    "_partition_date": pl.Date,
}
