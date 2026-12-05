import type { StatusView } from "../wire";
export const status: StatusView = {
  "connection": {
    "state": "connected",
    "daemonVersion": "0.9.0"
  },
  "mode": "not_reported",
  "providers": [
    {
      "provider": "alpaca",
      "state": "connected",
      "detail": null
    },
    {
      "provider": "ibkr",
      "state": "unauthenticated",
      "detail": "no credentials"
    }
  ],
  "notices": [
    {
      "provider": "alpaca",
      "message": "symbol limit exceeded",
      "at": "1700000000000000001"
    }
  ],
  "views": {
    "names": [
      "Main"
    ],
    "active": "Main",
    "arrangement": {
      "columns": [
        {
          "id": "symbol",
          "visible": true,
          "width": null
        },
        {
          "id": "provider",
          "visible": true,
          "width": null
        },
        {
          "id": "assetClass",
          "visible": true,
          "width": null
        },
        {
          "id": "last",
          "visible": true,
          "width": null
        },
        {
          "id": "changePct",
          "visible": true,
          "width": null
        },
        {
          "id": "open",
          "visible": true,
          "width": null
        },
        {
          "id": "high",
          "visible": true,
          "width": null
        },
        {
          "id": "low",
          "visible": true,
          "width": null
        },
        {
          "id": "volume",
          "visible": true,
          "width": null
        },
        {
          "id": "bid",
          "visible": true,
          "width": null
        },
        {
          "id": "ask",
          "visible": true,
          "width": null
        },
        {
          "id": "fresh",
          "visible": true,
          "width": null
        },
        {
          "id": "data",
          "visible": true,
          "width": null
        },
        {
          "id": "lastSize",
          "visible": false,
          "width": null
        },
        {
          "id": "bidSize",
          "visible": false,
          "width": null
        },
        {
          "id": "askSize",
          "visible": false,
          "width": null
        },
        {
          "id": "close",
          "visible": false,
          "width": null
        },
        {
          "id": "priorClose",
          "visible": false,
          "width": null
        },
        {
          "id": "spread",
          "visible": false,
          "width": null
        },
        {
          "id": "mid",
          "visible": false,
          "width": null
        },
        {
          "id": "change",
          "visible": false,
          "width": null
        },
        {
          "id": "dayRange",
          "visible": false,
          "width": null
        },
        {
          "id": "tradeDataState",
          "visible": false,
          "width": null
        },
        {
          "id": "quoteDataState",
          "visible": false,
          "width": null
        },
        {
          "id": "dayDataState",
          "visible": false,
          "width": null
        },
        {
          "id": "lastTs",
          "visible": false,
          "width": null
        },
        {
          "id": "quoteTs",
          "visible": false,
          "width": null
        },
        {
          "id": "dayTs",
          "visible": false,
          "width": null
        }
      ],
      "sort": [],
      "filters": [],
      "brokerages": "all"
    }
  },
  "unserved": [
    {
      "key": "alpaca|equity|TSLA",
      "kinds": [
        "day"
      ]
    }
  ],
  "viewsError": null,
  "saveError": null,
  "actionError": null
};
