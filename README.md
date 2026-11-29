# Market search

A Swedish, Docker-ready multi-market listing watcher. The app supports saved searches, multi-select criteria, market/platform selection, SEK display, result cards, and optional email alerts for newly discovered listings.

## Run

1. Copy `.env.example` to `.env` and add a Tradera developer App ID and App Key from https://api.tradera.com/register.
2. Run `docker compose up --build -d`.
3. Open http://localhost:8000.

The ⚙ settings panel has General, email, and API Keys sections. Theme and default refresh interval are saved in SQLite. API keys, SMTP credentials, and email settings are encrypted with Fernet before being stored; set `APP_ENCRYPTION_KEY` in `.env` if you want to manage the encryption key yourself. Otherwise, the app generates and persists one alongside the database. Tradera credentials saved in the panel override environment credentials; when absent, the app falls back to `TRADERA_APP_ID` and `TRADERA_APP_KEY`.

Email alerts are optional. Enter the recipient email, Gmail sender address, and Gmail app password in Settings. SMTP is preset to smtp.gmail.com over SSL on port 465. A test email can be sent to check the recipient address; it requires no click-through verification and is not required for alerts. Enable email individually for each watch. The app batches newly discovered listings into one message per watch refresh and retries failed delivery from its SQLite outbox. The first fetch after creating or editing a watch is silent so existing catalog results do not arrive as alerts. Mail is sent only while the app is running. Google SMTP normally requires an app password, which requires 2-Step Verification; a regular Google account password is usually rejected.

Vinted Sweden uses a live catalog integration. The app initializes a Swedish web session with `vinted-api-wrapper`, then reads the current catalog, filter facets, and listings from Vinted's Swedish API. It supports source sorting, category, brand, size, condition, color, material, keywords, and price filters; filter menus are populated from Vinted's own Swedish options. Vinted's API is undocumented and may change, so an update to the connector may be needed if its endpoints change. A custom JSON feed can override the built-in Vinted source.

Plick Sweden reads Plick's live `/produkter` search and its current category, size, and audience options. Sellpy Sweden queries the public Algolia catalog search configured by Sellpy's storefront. Its application ID and public search key are prefilled in Settings and can be changed there. Both sources return real listing IDs, prices, images, and product URLs; items not confirmed sold show “Status okänd”. A custom feed can override either built-in source.

Tradera uses its official REST API v4 advanced search endpoint. Grailed searches its public Algolia listing indexes and supports newest, price and facet filters. Depop can use API.SH's documented live search endpoint (requires the user's API.SH key) or a configured JSON feed. Ekvinta uses its public WooCommerce Store API at `/wp-json/wc/store/v1/products`; the connector reads product categories, brands, attributes and all pages, then maps its EUR prices and filters into the shared search. For supported sources, a custom JSON API/feed can override the built-in connector. Add the endpoint and optional key in Settings; responses must contain real listings, and the app never creates sample listings. URL templates support `{query}`, `{keywords}`, `{brands}`, `{category}`, `{size}`, `{condition}`, `{color}`, `{material}`, `{min_price}` and `{max_price}`. Responses may be a list or an object containing `items`, `results` or `listings`; each item needs `id`, `title` and `url`. Other common fields are normalized where available. Non-SEK prices are converted to SEK using Frankfurter's published reference rates, cached for one hour.

New searches select Vinted Sweden, Plick Sweden, Sellpy Sweden, Tradera, Depop, Grailed and Ekvinta by default; users can uncheck any source. Depop needs an API.SH key and Tradera needs developer credentials. Vestiaire Collective, Unmarket, Loopi, Nucha and Thrift+ are not currently offered because no working live connector is configured.

## Current limitations

- Tradera developer credentials are required for live results. Some source APIs do not return listing fields needed for all filters; filters are applied at the source where supported and locally where listing data includes the field.
- Live Vinted item status is not reliably exposed by the catalog API, so results show “Status okänd” until a source confirms an item is sold.
- Plick does not expose every shared filter in its search form. It applies categories, sizes, and audience at the source; other selected attributes are matched against the returned listing text and fields.
- Sellpy and Plick public search implementations may change, so their source adapters may need updates if their websites change.
- Ekvinta is a shop catalog, not a peer-to-peer marketplace. Its public Store API returns currently published products, EUR prices and stock state; the connector converts prices to SEK and maps site attributes such as brand, waist, color, material and gender.
- Depop's provider currently offers price sorting but not a newest sort, and its search is scoped to the US market. Each API.SH search request costs one credit.
- The one-minute refresh interval is the default. A lower bound is enforced to avoid excessive polling.
- Email requires working Gmail credentials; no mail service is bundled by default.
- Listings whose sale state cannot be confirmed are marked “Status okänd”. Confirmed sold listings are excluded from results.
