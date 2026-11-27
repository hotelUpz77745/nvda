# Path: NewsBot/API/BINANCE/cms_client.py
# Role: Публичный REST-адаптер новостного CMS Binance (Контур 2 детектора делистинга, из CLAVA)

from __future__ import annotations

from typing import Any, Dict, List, Optional

import requests

from NewsBot.API.BINANCE.rest_client import HttpTransportFn


class BinanceCmsNewsClient:
    """Клиент каталога объявлений Binance CMS для Контура 2 детектора делистинга."""

    CMS_BASE_URL: str = "https://www.binance.com"
    CMS_CATALOG_PATH: str = "/bapi/composite/v1/public/cms/article/catalog/list/query"
    CMS_DETAIL_PATH: str = "/bapi/composite/v1/public/cms/article/detail/query"

    def __init__(self, transport: Optional[HttpTransportFn] = None):
        self._session = requests.Session()
        self._transport = transport

    def _get_json(self, path: str, params: Dict[str, Any], timeout_sec: float) -> Optional[Dict[str, Any]]:
        url = f"{self.CMS_BASE_URL}{path}"
        headers = {"User-Agent": "NewsBot/1.0", "Accept": "application/json"}
        if self._transport is not None:
            data = self._transport("GET", url, headers, params, float(timeout_sec))
            return data if isinstance(data, dict) else None
        resp = self._session.get(url, headers=headers, params=params, timeout=float(timeout_sec))
        if resp.status_code != 200:
            return None
        data = resp.json()
        return data if isinstance(data, dict) else None

    def get_cms_articles(
        self,
        catalog_id: int,
        page_no: int,
        page_size: int,
        timeout_sec: float,
    ) -> Optional[List[Dict[str, Any]]]:
        data = self._get_json(
            self.CMS_CATALOG_PATH,
            params={"catalogId": int(catalog_id), "pageNo": int(page_no), "pageSize": int(page_size)},
            timeout_sec=timeout_sec,
        )
        if not isinstance(data, dict):
            return None
        inner = data.get("data")
        if isinstance(inner, dict):
            articles = inner.get("articles")
            if isinstance(articles, list):
                return articles
            catalogs = inner.get("catalogs")
            if isinstance(catalogs, list) and catalogs and isinstance(catalogs[0], dict):
                cat_articles = catalogs[0].get("articles")
                if isinstance(cat_articles, list):
                    return cat_articles
        return None

    def get_cms_article_detail(self, article_code: str, timeout_sec: float) -> Optional[Dict[str, Any]]:
        data = self._get_json(
            self.CMS_DETAIL_PATH,
            params={"articleCode": str(article_code)},
            timeout_sec=timeout_sec,
        )
        if isinstance(data, dict) and isinstance(data.get("data"), dict):
            return data["data"]
        return None
