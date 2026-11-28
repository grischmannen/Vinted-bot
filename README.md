# Market search

A Swedish, Docker-ready multi-market listing watcher. The app supports saved searches, multi-select criteria, market/platform selection, SEK display, result cards, and an in-app simulated notification record.

## Run

1. Copy `.env.example` to `.env` and add a Tradera developer App ID and App Key from https://api.tradera.com/register.
2. Run `docker compose up --build -d`.
3. Open http://localhost:8000.

The ⚙ settings panel has General and API Keys sections. Theme and default refresh interval are saved in SQLite. API keys are encrypted with Fernet before being stored; set `APP_ENCRYPTION_KEY` in `.env` if you want to manage the encryption key yourself. Otherwise, the app generates and persists one in the Docker data volume. Tradera credentials saved in the panel override environment credentials; when absent, the app falls back to `TRADERA_APP_ID` and `TRADERA_APP_KEY`.

Vinted Sweden uses a live catalog integration. The app initializes a Swedish web session with `vinted-api-wrapper`, then reads the current catalog, filter facets, and listings from Vinted's Swedish API. It supports source sorting, category, brand, size, condition, color, material, keywords, and price filters; filter menus are populated from Vinted's own Swedish options. Vinted's API is undocumented and may change, so an update to the connector may be needed if its endpoints change. A custom JSON feed can override the built-in Vinted source.

Plick Sweden reads Plick's live `/produkter` search and its current category, size, and audience options. Sellpy Sweden queries the public Algolia catalog search configured by Sellpy's storefront. Its application ID and public search key are prefilled in Settings and can be changed there. Both sources return real listing IDs, prices, images, and product URLs; items not confirmed sold show “Status okänd”. A custom feed can override either built-in source.

Tradera uses its official REST API v4 advanced search endpoint. For other sources, the app provides a real JSON API/feed adapter. Add the provider's search endpoint and optional API key in Settings; the endpoint must return real JSON listings, and the app never creates sample listings. URL templates support `{query}`, `{keywords}`, `{brands}`, `{category}`, `{size}`, `{condition}`, `{color}`, `{material}`, `{min_price}` and `{max_price}`. Responses may be a list or an object containing `items`, `results` or `listings`; each item needs `id`, `title` and `url`. Other common fields are normalized where available. Non-SEK prices are converted to SEK using Frankfurter's published reference rates, cached for one hour.

The generic adapter does not grant platform access. Depop, Grailed, Vestiaire Collective, Ekvinta, Unmarket, Loopi, Nucha and Thrift+ still need a catalog-search API/feed endpoint from the platform or an authorized provider. No private API credentials are bundled.

## Current limitations

- Tradera developer credentials are required for live results. Some source APIs do not return listing fields needed for all filters; filters are applied at the source where supported and locally where listing data includes the field.
- Live Vinted item status is not reliably exposed by the catalog API, so results show “Status okänd” until a source confirms an item is sold.
- Plick does not expose every shared filter in its search form. It applies categories, sizes, and audience at the source; other selected attributes are matched against the returned listing text and fields.
- Sellpy and Plick public search implementations may change, so their source adapters may need updates if their websites change.
- The one-minute refresh interval is the default. A lower bound is enforced to avoid excessive polling.
- Notification events are stored as simulated in-app records; no email, push, or messaging service is configured.
- Listings whose sale state cannot be confirmed are marked “Status okänd”. Confirmed sold listings are excluded from results.
