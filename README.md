# Market search

Självhostad Vinted-bevakning med FastAPI, PostgreSQL och Docker. Den gemensamma katalogarbetaren läser nya annonser från Vinted Sveriges delade katalogflöde och matchar dem mot användarnas bevakningar.

## Kör lokalt

1. Kopiera `.env.example` till `.env` och skapa `BOOTSTRAP_ADMIN_CODE` och en beständig `APP_ENCRYPTION_KEY`.
2. Starta med `docker compose up --build -d`.
3. Öppna http://localhost:8000 och logga in med bootstrap-koden.
4. Skapa användarkonton från adminvyn. Vinted-insamlingen behöver ingen marknads-API-nyckel. Resend-nyckeln används bara för mejl.

Vinted-insamlingen kör query-free sidvis discovery enligt Vintracks öppna worker. Det gemensamma flödet hämtas högst en gång per fem minuter, annons-ID:n dedupliceras och nya objekt matchas lokalt mot alla aktiva bevakningar. Sökord följer Vintracks modell: alla ord i en fras måste finnas i titel/märke och kommatecken skiljer alternativ. Vid HTTP 403/429 stannar insamlingen och väntar minst ett intervall innan nytt försök. Katalogflödet är begränsat och är ingen fullständig historisk dump av alla Vinted-annonser.

En direktsökning på Vinted hämtar upp till fem sidor per sökfras (96 annonser per sida) och begränsar det visade resultatet till 500 annonser totalt. Bevakningar fylls först med direktsökning och följs sedan via det gemensamma nya-annonsflödet.

Vinted V1 använder katalogen på `vinted.se`. Landinformation följer vad Vinted faktiskt returnerar för den katalogen. Ytterligare marknader byggs in stegvis i samma insamlingskärna.

## E-post

Admin kan konfigurera SMTP. Valfritt kan Resend användas med `RESEND_API_KEY` och `RESEND_FROM_EMAIL`. De inställningarna påverkar bara mejl, inte annonsinsamlingen.

## Licens

Vintrack-delar används/adaptas under MIT. Se `THIRD_PARTY_NOTICES.md` och `THIRD_PARTY_LICENSES.txt`.
