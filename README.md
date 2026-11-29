# Market search

En Docker-klar bevakningstjänst för annonser på flera marknadsplatser. Backend kör FastAPI; användare loggar in med engångskod, och varje användare ser bara sina egna bevakningar och annonser.

## Lokal körning

1. Kopiera `.env.example` till `.env` och fyll i de API-nycklar du använder.
2. Skapa starka, beständiga värden för `BOOTSTRAP_ADMIN_CODE` och `APP_ENCRYPTION_KEY`. Du kan skapa dem med `python -c "import secrets; print(secrets.token_urlsafe(32))"` respektive `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`. Spara dem säkert; byt inte krypteringsnyckel efter att hemligheter har sparats.
3. Kör `docker compose up --build -d` och öppna http://localhost:8000.
4. Logga in med `BOOTSTRAP_ADMIN_CODE`. Från adminpanelen skapar du användarkonton och delar ut deras engångskoder.

Compose startar PostgreSQL med en persistent Docker-volym. För enklare lokal körning utan Docker kan appen också använda SQLite genom att lämna `DATABASE_URL` tom och ange `DATABASE_PATH`.

## Render / publik drift

Använd PostgreSQL som separat persistent databas och konfigurera webbservicens `DATABASE_URL` med databasens interna anslutningsadress. Ange dessutom:

- `BOOTSTRAP_ADMIN_CODE`: lång slumpmässig engångskod för första admininloggningen. Ändra/ta bort den efter att första adminkontot skapats.
- `APP_ENCRYPTION_KEY`: beständig Fernet-nyckel. Behåll samma värde vid omstarter och deploys; den krypterar API- och SMTP-hemligheter.
- `COOKIE_SECURE=1`: krävs för säkra sessionscookies över HTTPS.
- Valfritt `LOGIN_CODE_PEPPER`: separat beständig hemlighet för hashning av inloggningskoder.
- `POLL_INTERVAL_SECONDS=5`: hur ofta schemaläggaren kontrollerar om en bevakning ska köras, inte hur ofta varje bevakning körs.

Standardintervallet per bevakning är 5 minuter. Konton kan få en längre minsta uppdateringstid och en maxgräns för antal bevakningar. Olika sökningar fördelas över intervallet så att de inte startar samtidigt. Identiska filter, marknader, sortering och intervall kan dela en hämtning och resultatet kopieras till respektive användares bevakning.

Om befintlig SQLite-data ska flyttas kör du `scripts/migrate_sqlite_to_postgres.py` en gång från en miljö som når PostgreSQL. Använd samma `APP_ENCRYPTION_KEY` som databasen redan använder och sätt `DATABASE_PATH`, `DATABASE_URL` samt `BOOTSTRAP_ADMIN_CODE`. Importen vägrar skriva över en databas som redan innehåller bevakningar eller annonser. Sessioner flyttas inte, så alla loggar in igen.

## Konton, e-post och API-observabilitet

Admin skapar konton, ändrar minsta uppdateringstid och bevakningskvot, pausar konton eller återställer en kod. Engångskoder visas bara när de skapas/återställs; användaren får en beständig inloggningscookie efter inloggning.

Varje användare anger sin egen mottagaradress. Admin konfigurerar SMTP-server, port, säkerhet (SSL, STARTTLS eller ingen kryptering), avsändaradress och eventuella inloggningsuppgifter. Testmejl kan skickas från adminpanelen och användarens inställningar. Första hämtningen av en ny bevakning sparar befintliga annonser tyst, så de skickas inte som nyhetsmejl.

Adminpanelen visar connectorns svarstid, senaste HTTP-svar, antal anrop, fel och kvotfel senaste dygnet. API:er skickar inte alltid tillbaka sina gränser; administratören kan ange kända anropsgränser och en gräns för långsam svarstid. Mätdata sparas i 30 dagar. HTTP-anrop genom appens `httpx`-klient instrumenteras automatiskt.

API-nycklar och SMTP-lösenord krypteras i databasen med Fernet. Lägg Tradera-nycklar och övriga API-konfigurationer i admininställningarna eller miljövariabler. Konfigurera SMTP innan e-postnotiser aktiveras.

## Källor

Appen innehåller anslutningar för Vinted, Plick, Sellpy, Tradera, Depop, Grailed och Ekvinta. Källornas API:er, begränsningar och fält skiljer sig åt. Vissa filter hanteras lokalt när källan inte stöder dem. Annonser med okänd säljstatus markeras som `Status okänd`; bekräftat sålda annonser filtreras bort.
