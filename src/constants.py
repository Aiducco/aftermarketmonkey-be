import typing

# Provider kind_name -> display name (used by parts API)
PROVIDER_DISPLAY_NAMES = {
    "ALLPRO_DISTRIBUTING": "AllPro Distributing",
    "TURN_14": "Turn 14",
    "KEYSTONE": "Keystone",
    "MEYER": "Meyer",
    "ATECH": "A-Tech",
    "DLG": "DLG",
    "ROUGH_COUNTRY": "Rough Country",
    "SDC": "SDC",
    "WHEELPROS": "Wheel Pros",
    "AUTOMATIC_DISTRIBUTORS": "Automatic Distributors",
    "CTP_DISTRIBUTORS": "CTP Distributors",
    "CROWN_AUTOMOTIVE": "Crown Automotive",
    "DIX_PERF_NORTH": "DIX Perf North",
    "EARL_OWEN": "Earl Owen",
    "ELITE_WHEEL": "Elite Wheel",
    "FASTCO": "FastCo",
    "GRANDWEST_ENTERPRISES": "GrandWest Enterprises",
    "HELMHOUSE": "HelmHouse",
    "THIBAULT": "Thibault",
    "MARCOR": "Marcor",
    "OVERLAND_VEHICLE_SYSTEMS": "Overland Vehicle Systems",
    "PARTS_AUTHORITY": "Parts Authority",
    "PARTS_CANADA": "Parts Canada",
    "PARTS_UNLIMITED": "Parts Unlimited",
    "PREMIER_PERFORMANCE": "APG (Premier)",
    "SSF_IMPORTED_AUTO_PARTS": "SSF Imported Auto Parts",
    "THE_WHEEL_GROUP": "The Wheel Group",
    "THIBERT": "Thibert",
    "WESTERN_POWER_SPORTS": "Western Power Sports",
    "XDP": "XDP",
    "ATD": "ATD",
    "VOSSEN": "Vossen",
    "TIRERACK": "TireRack",
    "MOTOR_STATE_DISTRIBUTING": "Motor State Distributing",
    "QUADRATEC": "Quadratec",
    "TRI_STATE": "Tri-State",
    "THOROUGHBRED_DIESEL": "Thoroughbred Diesel",
    "NTW": "NTW",
    "SB": "S&B Filters",
    "RANDYS_WORLDWIDE": "RANDYS Worldwide",
    "DEMON": "Demon Powersports",
}

# Provider kind_name -> image URL (used by parts API)
PROVIDER_IMAGE_URLS = {
    "ALLPRO_DISTRIBUTING": "https://api.aftermarketscout.com/uploads/allpro_logo.png",
    "TURN_14": "https://api.aftermarketscout.com/uploads/t14_logo.png",
    "KEYSTONE": "https://api.aftermarketscout.com/uploads/keystone.png",
    "MEYER": "https://api.aftermarketscout.com/uploads/meyer_logo.png",
    "ATECH": "https://api.aftermarketscout.com/uploads/atech_logo.png",
    "DLG": "https://api.aftermarketscout.com/uploads/dlg_logo.png",
    "ROUGH_COUNTRY": "https://api.aftermarketscout.com/uploads/rough_country.png",
    "SDC": "",
    "WHEELPROS": "https://api.aftermarketscout.com/uploads/wheel_pros_logo.png",
    "AUTOMATIC_DISTRIBUTORS": "https://api.aftermarketscout.com/uploads/automatic_distributors_logo.png",
    "CTP_DISTRIBUTORS": "https://api.aftermarketscout.com/uploads/ctp_distributors_logo.png",
    "CROWN_AUTOMOTIVE": "https://api.aftermarketscout.com/uploads/crown_automotive_logo.png",
    "DIX_PERF_NORTH": "https://api.aftermarketscout.com/uploads/dix_perf_north_logo.png",
    "EARL_OWEN": "https://api.aftermarketscout.com/uploads/earl_owen_logo.png",
    "ELITE_WHEEL": "https://api.aftermarketscout.com/uploads/elite_wheel_logo.png",
    "FASTCO": "https://api.aftermarketscout.com/uploads/fastco_logo.png",
    "GRANDWEST_ENTERPRISES": "https://api.aftermarketscout.com/uploads/grandwest_logo.png",
    "HELMHOUSE": "https://api.aftermarketscout.com/uploads/helmet_house_logo.png",
    "THIBAULT": "https://api.aftermarketscout.com/uploads/thibault_logo.png",
    "MARCOR": "https://api.aftermarketscout.com/uploads/marcor_logo.png",
    "OVERLAND_VEHICLE_SYSTEMS": "https://api.aftermarketscout.com/uploads/overland_vehicle_systems_logo.png",
    "PARTS_AUTHORITY": "https://api.aftermarketscout.com/uploads/parts_authority_logo.png",
    "PARTS_CANADA": "https://api.aftermarketscout.com/uploads/parts_canada_logo.png",
    "PARTS_UNLIMITED": "https://api.aftermarketscout.com/uploads/parts_unlimited_logo.png",
    "PREMIER_PERFORMANCE": "https://api.aftermarketscout.com/uploads/apg_wholesale_logo.png",
    "SSF_IMPORTED_AUTO_PARTS": "https://api.aftermarketscout.com/uploads/ssf_logo.png",
    "THE_WHEEL_GROUP": "https://api.aftermarketscout.com/uploads/the_wheel_group_logo.png",
    "THIBERT": "https://api.aftermarketscout.com/uploads/thibert_logo.png",
    "WESTERN_POWER_SPORTS": "https://api.aftermarketscout.com/uploads/wps_logo.png",
    "XDP": "https://api.aftermarketscout.com/uploads/xdp_logo.png",
    "ATD": "https://api.aftermarketscout.com/uploads/atd_logo.png",
    "VOSSEN": "https://api.aftermarketscout.com/uploads/vossen_logo.png",
    "TIRERACK": "https://api.aftermarketscout.com/uploads/tirerack_logo.png",
    "MOTOR_STATE_DISTRIBUTING": "https://api.aftermarketscout.com/uploads/motor_state_logo.png",
    "QUADRATEC": "https://api.aftermarketscout.com/uploads/quadratec_logo.png",
    "TRI_STATE": "https://api.aftermarketscout.com/uploads/tristate.png",
    "THOROUGHBRED_DIESEL": "https://api.aftermarketscout.com/uploads/thoroughbred_diesel_logo.png",
    "NTW": "https://api.aftermarketscout.com/uploads/ntw_logo.png",
    "SB": "https://api.aftermarketscout.com/uploads/sb_logo.png",
    "RANDYS_WORLDWIDE": "https://api.aftermarketscout.com/uploads/randys_logo.png",
    "DEMON": "https://api.aftermarketscout.com/uploads/demon_logo.png",
}

# Public "open in distributor" links (parts API ``provider_go_to_link``); ``urllib.parse.quote`` at call sites.
# DLG: site search — brand + part in ``keywords`` so short part numbers alone are not ambiguous.
DLG_B2B_INVENTORY_SEARCH_URL_TEMPLATE = "https://www.dlgb2b.com/search?keywords={keywords}"
ATECH_INVENTORY_PART_URL_TEMPLATE = "https://www.atechmotorsports.com/parts/{part_slug}"
# ``AtechParts`` qty_* columns -> labels stored in ``ProviderPartInventory.warehouse_availability`` (parts API).
ATECH_DC_QTY_FIELD_TO_LOCATION_LABEL = {
    "qty_tallmadge": "Tallmadge, OH",
    "qty_sparks": "Sparks, NV",
    "qty_mcdonough": "McDonough, GA",
    "qty_arlington": "Arlington, TX",
}
# ``EliteWheelPartWheel`` / ``EliteWheelPartTire`` qty_* columns -> the workbook's own location
# labels, stored in ``ProviderPartInventory.warehouse_availability`` (parts API). Elite names its
# columns "<Location> Available"; any location outside this set is still ingested (kept in
# ``location_availability`` and counted in the total) but has no dedicated column yet.
ELITE_WHEEL_QTY_FIELD_TO_LOCATION_LABEL = {
    "qty_tampa": "Tampa, FL",
    "qty_atlanta": "Atlanta, GA",
    "qty_miami": "Miami, FL",
    "qty_decatur": "Decatur, AL",
}
# Workbook location label (the part before " Available") -> the qty_* column it lands in.
ELITE_WHEEL_LOCATION_TO_QTY_FIELD = {
    "Tampa": "qty_tampa",
    "Atlanta": "qty_atlanta",
    "Miami": "qty_miami",
    "Decatur": "qty_decatur",
}
# Premier Performance (APG Wholesale) warehouse qty fields -> user-facing location labels (FE display).
PREMIER_WAREHOUSE_QTY_FIELD_TO_LOCATION_LABEL = {
    "nv_qty": "Nevada",
    "ky_qty": "Kentucky",
    "wa_qty": "Washington",
}
ROUGH_COUNTRY_INVENTORY_SEARCH_URL_TEMPLATE = "https://www.roughcountry.com/search/{sku}"
# WheelPros' own part-number is the page slug directly (e.g. Nitto "N205-770" ->
# https://dl.wheelpros.com/us_en/n205-770.html) -- confirmed against a real WheelProsPart row.
WHEELPROS_INVENTORY_PART_URL_TEMPLATE = "https://dl.wheelpros.com/us_en/{part_slug}.html"

# DLG: AfterMarketScout SFTP relay (single fixed endpoint; DlgSFTPClient always uses these).
DLG_RELAY_SFTP_HOST = "5.161.121.143"
DLG_RELAY_SFTP_PORT = 22
DLG_RELAY_SFTP_DIRECTORY = "uploads"
# Same as ``src.integrations.clients.dlg.feed_spec`` expected remote basename.
DLG_INVENTORY_CSV_FILENAME = "dlg_inventory.csv"
# Inbox for dealers to forward DLG’s inventory file; reading/parsing TBD. Used in provider catalog copy only.
DLG_INVENTORY_FORWARD_TO_EMAIL = "support@aftermarketscout.com"
# CompanyProviders.credentials key: the dealer’s email that receives mail from DLG (identifies the tenant in forwards).
DLG_CREDENTIALS_EMAIL_FROM = "email_from"


def dlg_b2b_search_keywords(dlg_brand_name: typing.Optional[str], part_number: str) -> str:
    """DLG B2B search: combine brand label and part number so queries are specific (not e.g. a short code alone)."""
    bn = (dlg_brand_name or "").strip()
    pn = (part_number or "").strip()
    if bn and pn:
        return "{} {}".format(bn, pn)
    return pn or bn


# CompanyProviders.credentials JSON key for Rough Country: jobber Excel URL (required per connection).
ROUGH_COUNTRY_CREDENTIALS_FEED_URL = "feed_url"

# XDP connect-flow credential keys. "markup" is the cost basis for every brand XDP resells;
# "feed_url" is the optional per-dealer CSV covering XDP's own brand (real COST + numeric stock).
# See integrations/services/xdp.py and _validate_xdp_connection in api/services/integrations.py.
XDP_CREDENTIALS_MARKUP = "markup"
XDP_CREDENTIALS_FEED_URL = "feed_url"

# Rough Country ORDER credentials (EDI over Alluvia-hosted FTP) -- a separate namespace from the
# jobber feed above, living on CompanyProviderOrderAccount like every other distributor's order
# credentials. Alluvia issues each shop its own FTP login AND its own ISA/GS trading-partner id,
# so all three are per company; Rough Country's own id is not (see
# settings.ROUGH_COUNTRY_EDI_RECEIVER_ID_TEST / _PRODUCTION).
ROUGH_COUNTRY_EDI_CREDENTIALS_FTP_USER = "ftp_user"
ROUGH_COUNTRY_EDI_CREDENTIALS_FTP_PASSWORD = "ftp_password"
ROUGH_COUNTRY_EDI_CREDENTIALS_SENDER_ID = "edi_sender_id"
# "test" (default) or "production". One field rather than letting a shop type Rough Country's
# receiver id themselves: the receiver id and ISA15 must agree, and a mismatch is how a test
# file ends up placing a real order.
ROUGH_COUNTRY_EDI_CREDENTIALS_ENVIRONMENT = "edi_environment"
# Per-account override of Alluvia's hostname. Not offered on the connection form: Alluvia runs
# one platform host for every dealer, so settings.ROUGH_COUNTRY_EDI_FTP_HOST is the single place
# it changes. Kept readable here so a one-off dealer on a different host needs a credential, not
# a release.
ROUGH_COUNTRY_EDI_CREDENTIALS_FTP_HOST = "ftp_host"

# Alluvia host and provision Rough Country's EDI mailboxes, so they -- not Rough Country -- are
# who actually issues a dealer's FTP login. Rough Country still has to authorise the request
# first (their customer service team owns that), which is why the dealer emails Rough Country
# and copies Alluvia rather than going straight to Alluvia.
ALLUVIA_EDI_CONTACT_NAME = "Michael McBride"
ALLUVIA_EDI_CONTACT_EMAIL = "michaelm@alluviaplatform.com"

# Rough Country's own EDI owner. A dealer's request is authorised by Rough Country's customer
# service team, but this is who runs the EDI programme and told us EDI is their preferred
# ordering channel -- copying him keeps a request from stalling in a queue that does not know
# what EDI is.
ROUGH_COUNTRY_EDI_CONTACT_NAME = "Jonathan Thompson"
ROUGH_COUNTRY_EDI_CONTACT_EMAIL = "jthompson1@roughcountry.com"
# Alluvia restricts their FTP by source IP. From an unlisted address every port silently times
# out rather than refusing, so this is the first thing to check when ordering "does nothing".
ROUGH_COUNTRY_EDI_ALLOWLIST_IP = "5.161.121.143"


# ==========================================================================================
# S&B Filters (S&B Tactical Filters / JLT) — two shared Google Sheets for catalog + fitment,
# plus a per-company emailed live-inventory file on our relay.
#
# S&B publishes no per-dealer feed and has no API. Everything static — pricing, specs, fitment,
# imagery — comes from two workbooks S&B maintain and share with their whole dealer network, so
# the URLs live here rather than in CompanyProviders.credentials (contrast Rough Country, where
# every dealer has their own jobber URL):
#
#   * pricing master ("S&B and JLT Product Pricing Master"): tabs ``All Product Info`` (the
#     catalog, header on row 3), ``Fitment`` (sku/Year/Make/Model/Engine), ``Notes`` (dealer
#     terms) and ``miva export`` (a legacy storefront dump whose ``YEAR_MAKE_MODEL_ENGINE``
#     column carries fitment for thousands of older SKUs the Fitment tab no longer lists).
#   * Shopify export ("S&B Shopify Export with Fitment and Images"): product imagery, HTML
#     descriptions and a third fitment spelling (``convermax.fitment``).
#
# The one genuinely per-company number is which dealer price level the company is on: Level 1 is
# the base dealer price, Level 2 needs $5,000+ in annual purchases (S&B's own note on the sheet)
# and is not retroactive. That is a fact about the dealer, not about the file, so it is stored on
# the connection as ``pricing_level`` — see SB_CREDENTIALS_PRICING_LEVEL below.
# ==========================================================================================
SB_PRICING_MASTER_SHEET_ID = "16ip6rkPxZdlNvR5ypsDoHsM3P5BCQKnNBfBRoGBQTgM"
SB_SHOPIFY_EXPORT_SHEET_ID = "1zK8Y6vtRy0eZnmQZbvUdaAAk4C1CMUqFrEOPrvzxlaQ"
# Google Sheets' own xlsx export endpoint — one request returns every tab, which is why the
# workbooks are read as Excel rather than per-tab CSV (the CSV endpoint needs a gid per tab).
SB_SHEET_EXPORT_URL_TEMPLATE = "https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=xlsx"

# Dealer price levels on the pricing master's ``Level 1`` / ``Level 2`` columns.
SB_PRICING_LEVEL_1 = 1
SB_PRICING_LEVEL_2 = 2
SB_PRICING_LEVELS = (SB_PRICING_LEVEL_1, SB_PRICING_LEVEL_2)
SB_DEFAULT_PRICING_LEVEL = SB_PRICING_LEVEL_1
# Which retail column a company's ProviderPartCompanyPricing.retail_price/msrp comes from.
SB_PRICE_REGION_US = "US"
SB_PRICE_REGION_CA = "CA"
SB_PRICE_REGIONS = (SB_PRICE_REGION_US, SB_PRICE_REGION_CA)
SB_DEFAULT_PRICE_REGION = SB_PRICE_REGION_US

# CompanyProviders.credentials["feed"] keys.
SB_CREDENTIALS_PRICING_LEVEL = "pricing_level"
SB_CREDENTIALS_PRICE_REGION = "price_region"

# Live inventory: the dealer emails S&B with "Live Inventory" in the subject, then forwards S&B's
# reply here; support drops the attachment in that company's relay folder under this name.
SB_INVENTORY_FORWARD_TO_EMAIL = "support@aftermarketscout.com"
SB_INVENTORY_REQUEST_EMAIL = "sales@sbfilters.com"
SB_INVENTORY_REQUEST_SUBJECT = "Live Inventory"
# Same shared relay every relay-provisioned provider uses (see DLG above and the Crown client).
# RANDYS Worldwide -- public Convermax search index (catalog + fitment of record).
#
# Hard-won endpoint facts, all verified against the live index on 2026-10-28. Each of the first
# three fails by returning a plausible HTTP 200, so none of them is safe to "simplify":
#   * ``page`` is 0-BASED. Looping 1..N silently drops the first page -- measured at 5,000 of
#     17,314 products lost, with no error anywhere.
#   * the text parameter is ``query``, NOT ``q``. ``q`` is accepted and ignored, returning the
#     entire unfiltered catalog, which reads downstream as "this search matched everything".
#   * ``pagesize`` caps at 10,000 AND the offset must stay inside the result set:
#     pagesize=10000&page=1 is a 400, not a short final page. 5,000 x 4 pages covers the catalog.
# Facets are indexed and lower-cased: facet.0.field=Year&facet.0.selection=2015&facet.1...
# ``query`` also wraps matches in <b> tags *inside sku and title*, so the catalog sweep is
# deliberately facet/paging only -- never query -- and needs no un-highlighting.
RANDYS_CONVERMAX_BASE_URL = "https://randys-worldwide.myconvermax.com"
RANDYS_CONVERMAX_SEARCH_PATH = "search.json"
RANDYS_CONVERMAX_FITMENTS_PATH = "ymm/fitments.json"
RANDYS_CONVERMAX_PAGE_SIZE = 5000
RANDYS_CONVERMAX_MAX_PAGE_SIZE = 10000
# ymm/fitments.json truncates at 1000 rows and honours no offset parameter whatsoever (count,
# pageSize, limit, skip, from, page and offset were all confirmed ignored). Only "Many Fitments"
# universals get anywhere near it -- the 15,803 Vehicle Specific parts average 17 rows -- so the
# cap is recorded rather than worked around. A part that comes back exactly at the cap is logged.
RANDYS_CONVERMAX_FITMENT_ROW_CAP = 1000

# Shopify storefront, used only to enrich what Convermax does not carry: body_html, the full
# image list, tags and per-variant grams. 250/page, ~70 pages.
RANDYS_SHOPIFY_BASE_URL = "https://www.randysworldwide.com"
RANDYS_SHOPIFY_PRODUCTS_PATH = "products.json"
RANDYS_SHOPIFY_PAGE_SIZE = 250

# Inventory push. The file name carries a YYMMDDHHMM stamp (Inventory_RWW_2610270310.csv), so the
# client lists the folder and takes the newest match instead of a fixed name. Columns: Item,Stock
# -- Item joins to RandysPart.sku exactly (verified: "AK R-J01" is a real catalog sku).
RANDYS_RELAY_SFTP_HOST = "5.161.121.143"
RANDYS_RELAY_SFTP_PORT = 22
RANDYS_RELAY_SFTP_DIRECTORY = "uploads"
RANDYS_INVENTORY_FILENAME_PREFIX = "Inventory_RWW_"
RANDYS_INVENTORY_FILENAME_SUFFIX = ".csv"

# Per-company dealer cost. RANDYS have not delivered a pricing file yet, so the prefix below is
# our own guess, mirroring the inventory name they do send -- it is a PLACEHOLDER, and it is read
# through a setting precisely so the real name can be set without a deploy the moment the rep
# confirms it (same arrangement Tri-State's feed names are in, for the same reason).
#
# The parser is header-driven rather than positional for the same reason: whatever they call the
# cost column, a file with a header will be read. Until one lands, the pricing pass is a logged
# no-op and RandysCompanyPricing carries published retail with a null cost -- never a guess at
# one. See services.randys.sync_randys_company_pricing_for_company_provider.
# Connect-flow credential key. Optional, unlike XDP's: RANDYS will deliver real per-dealer cost,
# and until they do this markup is the stand-in so a connected company still has a cost basis
# rather than being shown RANDYS' retail as if it were their own price. Feed cost always wins
# once a file lands -- see services.randys.sync_randys_company_pricing_for_company_provider.
RANDYS_CREDENTIALS_MARKUP = "markup"

RANDYS_PRICING_FILENAME_PREFIX = "Pricing_RWW_"
RANDYS_PRICING_FILENAME_SUFFIX = ".csv"
# Candidate header names, lower-cased and stripped of spaces/underscores before comparison.
RANDYS_PRICING_ITEM_COLUMNS = ("item", "itemnumber", "sku", "partnumber", "part")
RANDYS_PRICING_COST_COLUMNS = ("cost", "yourprice", "dealercost", "dealerprice", "net", "netprice")
RANDYS_PRICING_JOBBER_COLUMNS = ("jobber", "jobberprice")
RANDYS_PRICING_MAP_COLUMNS = ("map", "mapprice", "minimumadvertisedprice")
RANDYS_PRICING_RETAIL_COLUMNS = ("retail", "retailprice", "msrp", "list", "listprice")

SB_RELAY_SFTP_HOST = "5.161.121.143"
SB_RELAY_SFTP_PORT = 22
SB_RELAY_SFTP_DIRECTORY = "uploads"
# Accepted basenames for that file, in preference order. S&B has not yet delivered one, so the
# parser is header-driven rather than pinned to a column layout — see
# src.integrations.clients.sb.feed_spec for what it looks for and what happens when it can't
# find it.
SB_INVENTORY_FILENAMES = (
    "sb_inventory.csv",
    "sb_inventory.xlsx",
    "sb_inventory.csv",
    "sb_inventory.xlsx",
)

# Public "open in distributor" link for the parts API (``provider_go_to_link``).
SB_INVENTORY_SEARCH_URL_TEMPLATE = "https://sbfilters.com/search?q={sku}"

# Which company S&B's brand mapping attaches BrandProviders/CompanyBrands to. Every other
# distributor uses the internal ``TICK_PERFORMANCE`` catalog company; S&B deliberately uses the
# live Trident Motorsports tenant instead.
#
# **Resolved by slug, not name, and that matters.** Production has two companies called
# "Trident Motorsports" -- id 12 (created 2026-03-17, zero users, zero connections, an abandoned
# duplicate signup) and id 16 (3 users, 19 distributor connections, the real one). A name lookup
# with ``.first()`` orders by id and would silently pick the empty shell, mapping every S&B brand
# onto a company nobody uses. Slugs are unique per company, so this cannot happen.
SB_MASTER_COMPANY_SLUG = "trident-motorsports-9992401f"
# Logging/diagnostics only -- never used to look the company up, for the reason above.
SB_MASTER_COMPANY_NAME = "Trident Motorsports"


# CompanyProviders.credentials JSON keys for Quadratec: two per-connection feed URLs. The catalog
# feed (pricingSheet_quad.xlsx: Quadratec PN, MPN, Description, UPC, Brand, Retail/Wholesale price,
# Shipping Surcharge) and the pricing/inventory feed (quadratec_wholesale.csv: Quadratec Part No,
# Part No, Description, Brand, per-warehouse + total inventory, Cost, Surcharge, UPC, MAP). Both key
# on the Quadratec part number. While these are collected per connection, the ingest currently reads
# two bundled static files (see src.integrations.clients.quadratec.client DEFAULT_*_LOCAL_FILE) so a
# connection can be provisioned before the dealer's live URLs are wired up.
QUADRATEC_CREDENTIALS_CATALOG_FEED_URL = "catalog_feed_url"
QUADRATEC_CREDENTIALS_PRICING_FEED_URL = "pricing_feed_url"

# CompanyProviders.credentials JSON keys for Elite Wheel & Tire. Elite drops one
# TriWeeklyUpdate<MM-DD-YYYY>.xlsx per update (three per week) holding the whole warehouse
# snapshot -- a worksheet per wheel manufacturer plus a Tires sheet. Two transports read the same
# workbook (see src.integrations.clients.elite_wheel.client):
#   * the dealer's own SFTP account (sftp_host/sftp_port/sftp_user/sftp_password, optional
#     sftp_directory) -- what Elite hands out from their inventory request form, and the only
#     source that carries dealer prices;
#   * Elite's public inventory share (public_share_id, optionally public_share_url for a different
#     host) -- inventory only, no prices, used until a dealer account is provisioned.
# A connection with SFTP credentials uses SFTP; otherwise it falls back to the public share. Set
# ELITE_WHEEL_FORCE_PUBLIC_SHARE=True in settings to pin every connection to the public share.
ELITE_WHEEL_CREDENTIALS_SFTP_HOST = "sftp_host"
ELITE_WHEEL_CREDENTIALS_SFTP_PORT = "sftp_port"
ELITE_WHEEL_CREDENTIALS_SFTP_USER = "sftp_user"
ELITE_WHEEL_CREDENTIALS_SFTP_PASSWORD = "sftp_password"
ELITE_WHEEL_CREDENTIALS_SFTP_DIRECTORY = "sftp_directory"
ELITE_WHEEL_CREDENTIALS_PUBLIC_SHARE_ID = "public_share_id"
ELITE_WHEEL_CREDENTIALS_PUBLIC_SHARE_URL = "public_share_url"

# CompanyProviders.credentials JSON key for Vossen: AfterMarket.aspx CSV feed URL (required per connection).
VOSSEN_CREDENTIALS_FEED_URL = "feed_url"
VOSSEN_FEED_URL_HOST_PREFIX = "http://inventory.vossenwheels.com/"
# Percent *off* the feed's Price column (0-100) this company's dealer cost is computed from --
# cost = Price * (1 - discount_percent / 100). Same shape as WheelPros' wheel_markup/etc (see
# src.integrations.services.wheelpros.dealer_cost_from_msrp) but a single field since Vossen has
# only one feed/price column, not a per-category one.
VOSSEN_CREDENTIALS_DISCOUNT_PERCENT = "discount_percent"

# CompanyProviders.credentials JSON keys for TireRack's SFTP feed (password-only auth --
# confirmed live that public-key auth fails for this account while password auth succeeds, see
# src.integrations.clients.tirerack.client.TireRackSFTPClient).
TIRERACK_CREDENTIALS_SFTP_HOST = "sftp_host"
TIRERACK_CREDENTIALS_SFTP_PORT = "sftp_port"
TIRERACK_CREDENTIALS_SFTP_USER = "sftp_user"
TIRERACK_CREDENTIALS_SFTP_PASSWORD = "sftp_password"

# CompanyProviders.credentials JSON keys for NTW's feed. NTW is the wholesale arm of TBC
# Corporation, and the feed is a TBC MOVEit Transfer server: one per-dealer account, landing a
# headerless CSV in that dealer's own ``/<Dealer Name>/Outbound`` folder four times a day. Host and
# port are fixed (MOVEit is a single tenant, confirmed live 2026-10-27), so a connection carries
# only the login -- same reasoning as Motor State, where host/port being fixed means two fields
# instead of four and no typo'd hostnames in support tickets.
#
# The feed needs the login and nothing else. The dealer's NTW account number lives on the order
# account (NTW_ORDER_CREDENTIALS_CUSTOMER_ID) because only the two APIs use it -- it was briefly
# a required field here, which would have blocked a dealer who had their MOVEit login but not
# yet their account number from connecting a feed that works without it.
NTW_CREDENTIALS_SFTP_USER = "sftp_user"
NTW_CREDENTIALS_SFTP_PASSWORD = "sftp_password"
# Fixed transport, overridable per connection only for a migration or a test double.
NTW_CREDENTIALS_SFTP_HOST = "sftp_host"
NTW_CREDENTIALS_SFTP_PORT = "sftp_port"
NTW_SFTP_DEFAULT_HOST = "moveit.tbccorp.com"
NTW_SFTP_DEFAULT_PORT = 22
# The dealer's drop folder, relative to the SFTP home (MOVEit lands the account in /<Dealer Name>).
NTW_SFTP_OUTBOUND_DIRECTORY = "Outbound"
# Feed files are DELTI_<10-digit account>_<YYYYMMDDHHMMSS>.csv. The timestamp is unique and
# monotonic, and MOVEit exposes no content hash, so that stamp is the ingest watermark.
NTW_FEED_FILENAME_PREFIX = "DELTI_"
NTW_FEED_FILENAME_SUFFIX = ".csv"

# CompanyProviderOrderAccount.credentials keys for NTW's two TBC APIs (inventory AND ordering).
#
# The client id/secret are PER-DEALER, not ours: each dealer signs in to TBC's developer portal
# with their own NTW login, creates an application, and subscribes it to the InventoryService
# and OrderService plans. So every connected company brings its own gateway credentials, and
# there is no single application of ours to provision -- which is also why an unsubscribed app
# fails with 403 "Not registered to plan" rather than a credential error.
#
# They live on the ORDER account even though on-demand stock checks need them too. That is the
# same split Keystone already has, where CheckInventory is part of the order service rather than
# the feed; see src.integrations.live_inventory.registry's docstring on credential namespaces.
#
# ``customer_id`` is accepted on either namespace -- the onboarding card collects it with the
# feed login, since the dealer gets it from the same rep -- and the order account's own value
# wins when both are present. See orders/ntw.py.
NTW_ORDER_CREDENTIALS_CLIENT_ID = "client_id"
NTW_ORDER_CREDENTIALS_CLIENT_SECRET = "client_secret"
NTW_ORDER_CREDENTIALS_CUSTOMER_ID = "customer_id"
# dealerCode and storeNumber are deliberately NOT collected. Both are optional on TBC's side
# and redundant once customerId is present -- the Order Service spec says so outright: "If
# customerId exist in the request then DealerCode is not required". Asking a dealer for two
# values that change nothing is two more ways for onboarding to stall. The API client still
# accepts them, so a future per-location case can pass them without a schema change.

# CompanyProviders.credentials JSON keys for Helmet House. Plain FTP on port 21 (no TLS -- their
# server offers none), host fixed in settings, so a connection only carries the login. Unlike every
# other distributor here this is NOT a per-dealer account: Helmet House publishes one shared login
# for their whole feed, so every connected company reads the same file and therefore sees the same
# dealer cost. Prices are still stored per company (HelmetHouseCompanyPricing) so the master pricing
# layer keys the same way as every other provider, and so the day Helmet House does issue per-dealer
# logins nothing downstream has to change.
#
# Never hardcode the shared username/password here -- it would commit a live credential to the repo
# and surface it in the public provider catalog response. Dealers get it from Helmet House and enter
# it themselves (see the HELMHOUSE entry in PROVIDER_CATALOG).
HELMET_HOUSE_CREDENTIALS_FTP_HOST = "ftp_host"
HELMET_HOUSE_CREDENTIALS_FTP_PORT = "ftp_port"
HELMET_HOUSE_CREDENTIALS_FTP_USER = "ftp_user"
HELMET_HOUSE_CREDENTIALS_FTP_PASSWORD = "ftp_password"
# Optional per-connection override of the catalog filename (see the client's CATALOG_FILENAMES for
# the default preference order).
HELMET_HOUSE_CREDENTIALS_CATALOG_FILENAME = "catalog_filename"

# Motor State Distributing: catalog, stock and pricing all come from the dealer's own FTP feed
# file, so a connection needs the FTP login rather than the API key it used to ask for. The
# file is named after the account number carried in the login itself
# (853809@motorstateftp.com -> 853809.csv), and host/port are fixed, so those two fields are
# the whole form.
MOTOR_STATE_CREDENTIALS_FTP_USER = "ftp_user"
MOTOR_STATE_CREDENTIALS_FTP_PASSWORD = "ftp_password"
# Optional second account used for content only (image URL, category levels, long description).
# Motor State enables those columns per account, and the account that has them is not
# necessarily the one with the freshest stock -- when they differ, the main login above drives
# catalog/stock/price and this one supplies content.
MOTOR_STATE_CREDENTIALS_CONTENT_FTP_USER = "content_ftp_user"
MOTOR_STATE_CREDENTIALS_CONTENT_FTP_PASSWORD = "content_ftp_password"
# The API key is no longer used for ingest. It stays because order placement will need it.
MOTOR_STATE_CREDENTIALS_API_KEY = "api_key"

# Helmet House brand column -> the name we resolve against Brands. Their Brand column carries a few
# in-house abbreviations that would otherwise never match ("T/M" is Tourmaster, whose own parts also
# appear spelled out in the descriptions), plus two buckets that are not brands at all ("MISC",
# "BAGS" -- shields, decals, luggage). Those two are folded into a Helmet House house brand rather
# than creating literal MISC/BAGS brands in the catalog.
#
# The last two entries pin a name the shared fuzzy matcher resolves to the wrong Brands row, both
# verified against live data:
#   * "HJC" fuzzy-matches both HJC HELMETS and HJC MOTORSPORTS - INACTIVE, and
#     best_fuzzy_brand_match breaks the tie on the longest name -- so all 10,363 HJC parts would
#     land on the inactive stub (1 master part, 0 of the feed's numbers) instead of HJC HELMETS
#     (1,652 master parts, 210 of the feed's numbers already present).
#   * "SENA" already resolves correctly, but is pinned so the mapping cannot drift if another
#     SENA* brand is ever created.
#
# "ALPINESTARS" is pinned for a different reason: the catalog carries three Alpinestars rows
# (RACE, MX, USA) and none is a natural parent, so the choice is a taxonomy decision rather than
# something the data settles -- the feed's 3,973 parts UPC-match only 26 rows in RACE and 13 in
# MX. RACE is where Western Power Sports, the closest peer powersports distributor, keeps its
# 4,187 Alpinestars parts, so sending Helmet House there is what lets the same physical part from
# the two of them resolve to one master part.
HELMET_HOUSE_HOUSE_BRAND_NAME = "HELMET HOUSE"
HELMET_HOUSE_BRAND_ALIASES = {
    "T/M": "TOURMASTER",
    "100 %": "100%",
    "MISC": HELMET_HOUSE_HOUSE_BRAND_NAME,
    "BAGS": HELMET_HOUSE_HOUSE_BRAND_NAME,
    "HJC": "HJC HELMETS",
    "SENA": "SENA TECHNOLOGIES",
    "ALPINESTARS": "ALPINESTARS RACE",
}

# Brands that must never be resolved by the fuzzy word-prefix phase -- exact and compact-key
# matching only, otherwise create the brand.
#
# fuzzy_brand_name_matches treats a single token that is a >=3-character prefix of the other as a
# match, so "FASTHOUSE" matches the unrelated existing brand "FAST" (Fuel Air Spark Technology, an
# EFI brand) and would drag all 9,386 Fast House apparel parts onto it. Confirmed against live
# data: 0 of the feed's 9,385 Fast House part numbers exist under FAST or FAST SHAFTS, while the
# brands the matcher gets right overlap by 2-23%. Fast House has no existing Brands row, so the
# correct outcome is to create one.
#
# This is a guard for this feed only; the shared matcher is used by a dozen other providers whose
# existing mappings would shift if its tie-breaking were changed.
HELMET_HOUSE_EXACT_MATCH_ONLY_BRANDS = frozenset({"FASTHOUSE"})

# WheelPros SFTP feed paths (relative; leading / added by client when downloading)
WHEELPROS_FEED_PATHS = {
    "wheel": "CommonFeed/USD/WHEEL/wheelInvPriceData.csv",
    "tire": "CommonFeed/USD/TIRE/tireInvPriceData.csv",
    "accessories": "CommonFeed/USD/ACCESSORIES/accessoriesInvPriceData.csv",
}

# Egress IP dealers must add under My Profile -> My IPs in Keystone's SDK portal. Keystone
# IP-allowlists per SDK key for both the FTP feed and the order API, and neither Keystone client
# goes through a proxy (unlike Meyer, see MEYER_ORDER_PROXY_URL) — so this is the app server's own
# outbound address, the same box as the relay SFTP host above. Shown verbatim in Keystone's
# installation instructions; if the server ever moves, every connected dealer has to re-enter it,
# so change this and the copy together.
KEYSTONE_ALLOWLIST_IP = "5.161.121.143"

# Wrapper for the blocks in installation_instructions_html a dealer is meant to copy out — relay
# endpoint details, draft emails to a distributor rep. Styles are inline because the panel renders
# this HTML with no stylesheet of its own: a bare <blockquote> came out flush with the body copy,
# so the draft email read as more instructions instead of something to send. Greys are rgba around
# mid-grey so the box reads the same on a light or dark panel background. If the frontend ever
# strips style attributes this degrades to an unstyled div — no worse than the blockquote was.
_INSTRUCTIONS_CALLOUT_STYLE = (
    "border:1px solid rgba(127,127,127,0.3);border-radius:8px;"
    "padding:4px 16px;margin:16px 0;background:rgba(127,127,127,0.08);"
)
_CALLOUT_OPEN = '<div style="' + _INSTRUCTIONS_CALLOUT_STYLE + '">'

"""
Provider catalog: list of all available providers for the integrations catalog.
Used by seed_providers command and catalog endpoint.
Each provider maps to BrandProviderKind; connection status comes from company_providers.
"""
from src import enums

PROVIDER_CATALOG = [
    {
        "kind": enums.BrandProviderKind.TURN_14,
        "name": "Turn 14",
        "description": "Access real-time inventory, pricing, and product data from Turn 14 Distribution.",
        "icon_url": "https://api.aftermarketscout.com/uploads/t14_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["client_id", "client_secret"],
        # Order-placement credentials (Turn 14 Electronic Order API) — same OAuth2 client
        # id/secret shape as the feed above, but declared and validated as a distinct namespace
        # like every other distributor: catalog-API and order-API access are separate permission
        # grants on Turn 14's side even when the credential *values* are the same pair, so
        # entering (and validating) them again here confirms order placement actually works
        # instead of assuming it does because the feed connected fine. See
        # _validate_turn14_order_connection in src/api/services/integrations.py.
        "order_connection_required_fields": ["client_id", "client_secret"],
        # Email-channel ordering — always available regardless of whether the API adapter above
        # is connected; see src.enums.OrderMethod and src/integrations/orders/email_order.py.
        # A company picks the channel per order account (Settings > Integrations > Ordering).
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        # Screenshots referenced below live in ``resources/uploads`` and are served from
        # ``{_UPLOADS}`` (same host/dir as every provider ``icon_url``) — add the PNG there and it
        # is reachable at that URL. Written literally instead of interpolated because _UPLOADS is
        # defined after PROVIDER_CATALOG.
        "installation_instructions_html": (
            "<p>Turn 14 connects with a <strong>Client ID</strong> and <strong>Client Secret</strong> from your "
            "Turn 14 API settings. API access needs Turn 14's approval, and new accounts start in "
            "<strong>test mode</strong>, so follow these steps in order.</p>"

            "<p><strong>1. Open your API settings</strong></p>"
            "<p>Sign in to Turn 14 and go to "
            "<a href=\"https://www.turn14.com/api_settings.php\" target=\"_blank\" rel=\"noopener noreferrer\">"
            "turn14.com/api_settings.php</a> (or <strong>SETTINGS &amp; DATA</strong> &rarr; "
            "<strong>API</strong>).</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/turn14_step1_api_settings_nav.png\" "
            "alt=\"Turn 14 top navigation with SETTINGS &amp; DATA and API highlighted\" "
            "style=\"max-width:100%;height:auto;\" /></p>"

            "<p><strong>2. Get production API access</strong></p>"
            "<p>Which case applies depends on what the page shows:</p>"
            "<ul>"
            "<li>You've never used the API: accept Turn 14's API terms and conditions and request "
            "access.</li>"
            "<li>The line under <strong>API Permissions</strong> mentions only "
            "<code>apitest.turn14.com</code>: you're in test mode. Click <strong>Request Production "
            "Access</strong>.</li>"
            "<li>It mentions both <code>apitest.turn14.com</code> and <code>api.turn14.com</code>: you already "
            "have production access. Go to step 3.</li>"
            "</ul>"
            "<p>In the <strong>Developers</strong> section, enter these details and click <strong>Save</strong> "
            "before requesting either kind of access:</p>"
            "<ul>"
            "<li>Company: <code>AfterMarketScout</code></li>"
            "<li>Name: <code>Gojko Hajdukovic</code></li>"
            "<li>Email: <code>support@aftermarketscout.com</code></li>"
            "</ul>"
            "<p>Turn 14 reviews each request on their side, so wait for their approval before continuing. "
            "Until production access is approved, your credentials will save but return no data.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/turn14_step3_request_production_access.png\" "
            "alt=\"Turn 14 Developers form filled in, with the Request Production Access button below the "
            "testing-server message\" style=\"max-width:100%;height:auto;\" /></p>"

            "<p><strong>3. Confirm your permissions</strong></p>"
            "<p>Under <strong>API Permissions</strong>, check that these are all ticked: <strong>Brands</strong>, "
            "<strong>Items</strong>, <strong>Inventory</strong>, <strong>Pricing</strong>, "
            "<strong>Quote</strong>, <strong>Order</strong>. If any are missing, email "
            "<a href=\"mailto:apisupport@turn14.com\">apisupport@turn14.com</a> with your account number and ask "
            "them to enable those.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/turn14_step4_api_permissions.png\" "
            "alt=\"Turn 14 API Permissions checklist with all endpoints ticked\" "
            "style=\"max-width:100%;height:auto;\" /></p>"

            "<p><strong>4. Connect the product feed</strong></p>"
            "<p>Under <strong>API Credentials</strong>, copy the <strong>Client ID</strong> and "
            "<strong>Client Secret</strong>. Paste them into the <strong>Product feed</strong> fields below and "
            "click <strong>Save feed credentials</strong>.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/turn14_step5_api_credentials.png\" "
            "alt=\"Turn 14 API Credentials section showing the Client ID and Client Secret fields\" "
            "style=\"max-width:100%;height:auto;\" /></p>"

            "<p><strong>5. Add an ordering account</strong></p>"
            "<p>Click <strong>+ Add account</strong> under <strong>Ordering</strong>, give it a label "
            "(e.g. &ldquo;Primary&rdquo;), paste the same Client ID and Client Secret, and click "
            "<strong>Add Account</strong>.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Credentials saved but no data?</strong> Production access hasn't been approved yet. "
            "Check step 2.</li>"
            "<li><strong>Feed works but orders fail?</strong> Check that <strong>Quote</strong> and "
            "<strong>Order</strong> are ticked (step 3). Turn 14 grants them separately from catalog "
            "access.</li>"
            "<li><strong>More than one Turn 14 account?</strong> Brick-and-mortar, drop-ship and per-location "
            "accounts each have their own credentials. Add each one as a separate ordering account, under its "
            "own label.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.KEYSTONE,
        "name": "Keystone",
        "description": "Access inventory and pricing from Keystone Automotive via FTP.",
        "icon_url": "https://api.aftermarketscout.com/uploads/keystone.png",
        "category": "Distributors",
        "connection_required_fields": ["ftp_user", "ftp_password"],
        # Order-placement credentials (Electronic Order Web Service, SOAP) — entirely separate
        # from the FTP catalog feed above. Optional: a company can connect the FTP feed without
        # ever filling these in; order placement simply stays unavailable until they do.
        "order_connection_required_fields": ["account_number", "security_key"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        # Screenshots live in ``resources/uploads`` and are served from ``{_UPLOADS}`` — see the
        # matching note on Turn 14 above. The allowlist IP is interpolated from
        # KEYSTONE_ALLOWLIST_IP rather than typed out, so the copy can't drift from the constant.
        "installation_instructions_html": (
            "<p><strong>Keystone</strong> uses two sets of credentials, both from Keystone's SDK portal:</p>"
            "<ul>"
            "<li><strong>FTP username and password</strong> for your inventory and dealer pricing</li>"
            "<li><strong>Account number</strong> and <strong>Production Key</strong> for orders and tracking</li>"
            "</ul>"
            "<p>Your Keystone Sales Rep has to grant access, and your SDK profile must be complete before "
            "anything connects, so follow these steps in order.</p>"

            "<p><strong>1. Email your Keystone Sales Rep</strong></p>"
            "<p>Skip this if you already have SDK portal login details and a Production Key. Otherwise, send "
            "the message below, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things set up for our Keystone account:</p>"
            "<ol>"
            "<li>SDK access, with both FTP inventory data and API ordering enabled</li>"
            "<li>A Production Key for our account</li>"
            "</ol>"
            "<p>I've copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"
            "<p>Your rep will reply with your SDK portal login.</p>"

            "<p><strong>2. Complete your SDK profile</strong></p>"
            "<p>Sign in at <a href=\"https://sdkportal.ekeystone.com/\" target=\"_blank\" "
            "rel=\"noopener noreferrer\">sdkportal.ekeystone.com</a> and scroll to <strong>My Profile</strong>. "
            "Keystone won't activate access until all three items are saved:</p>"
            "<ul>"
            "<li><strong>Registered Contacts:</strong> your contact details</li>"
            "<li><strong>My IPs:</strong> add <code>"
            + KEYSTONE_ALLOWLIST_IP +
            "</code>. Keystone blocks connections from any other address.</li>"
            "<li><strong>Signed NDA:</strong> sign and upload as directed</li>"
            "</ul>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/keystone_step2_sdk_profile.png\" "
            "alt=\"Keystone SDK portal, My Profile section\" style=\"max-width:100%;height:auto;\" /></p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/keystone_step2_allowlist_ip.png\" "
            "alt=\"AfterMarketScout Keystone panel with the IP address to allowlist highlighted\" "
            "style=\"max-width:100%;height:auto;\" /></p>"

            "<p><strong>3. Connect the product feed</strong></p>"
            "<p>In the SDK portal, copy your <strong>FTP Username</strong> and <strong>FTP Password</strong>. "
            "Paste them into the <strong>Product feed</strong> fields below and click <strong>Save feed "
            "credentials</strong>. The card will show <strong>Feed Connected</strong>.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/keystone_step3_ftp_credentials.png\" "
            "alt=\"Keystone SDK portal, FTP credentials\" style=\"max-width:100%;height:auto;\" /></p>"

            "<p><strong>4. Add an ordering account</strong></p>"
            "<p>Click <strong>+ Add account</strong> under <strong>Ordering</strong> and fill in:</p>"
            "<ul>"
            "<li><strong>Label:</strong> e.g. &ldquo;Primary&rdquo; or &ldquo;Dropship&rdquo;</li>"
            "<li><strong>Account Number:</strong> usually the numeric part of your SDK username "
            "(<code>123456admin</code> &rarr; <code>123456</code>)</li>"
            "<li><strong>Security Key:</strong> your Production Key. Test or development keys won't work.</li>"
            "</ul>"
            "<p>Click <strong>Add Account</strong>. The card will show <strong>Ordering Connected</strong>.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/keystone_step4_production_key.png\" "
            "alt=\"Keystone SDK portal, Production Key\" style=\"max-width:100%;height:auto;\" /></p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Saved but no data?</strong> Usually the IP address is missing. Check that "
            "<strong>My Profile &rarr; My IPs</strong> lists <code>"
            + KEYSTONE_ALLOWLIST_IP +
            "</code> exactly.</li>"
            "<li><strong>Feed works but orders fail?</strong> Check that you used the Production Key, not a "
            "test key, and that the account number matches your SDK username.</li>"
            "<li><strong>More than one Keystone account?</strong> Brick-and-mortar, drop-ship and per-location "
            "accounts each have their own account number and Production Key. Add each one, then use the "
            "<strong>&#8942;</strong> menu to set your default.</li>"
            "<li><strong>Don't know your Sales Rep?</strong> Contact Keystone customer service with your "
            "account number. Only Keystone can grant SDK access.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.ROUGH_COUNTRY,
        "name": "Rough Country",
        "description": "Access catalog, pricing, and fitment from Rough Country via jobber feed.",
        "icon_url": "https://api.aftermarketscout.com/uploads/rough_country.png",
        "category": "Distributors",
        "connection_required_fields": [ROUGH_COUNTRY_CREDENTIALS_FEED_URL],
        # Order-placement credentials (EDI X12 005010 over Alluvia-hosted FTP) — entirely
        # separate from the jobber feed above, and optional: a company can connect the feed
        # without ever filling these in, and ordering simply stays unavailable until they do.
        # Alluvia issues each dealer its own FTP login AND its own ISA/GS trading-partner id,
        # which is why the sender id is a per-company credential rather than a setting.
        "order_connection_required_fields": [
            ROUGH_COUNTRY_EDI_CREDENTIALS_FTP_USER,
            ROUGH_COUNTRY_EDI_CREDENTIALS_FTP_PASSWORD,
        ],
        # edi_environment is "test" (default) or "production", per company — one dealer can be
        # live while another is still testing. Anything but the exact word "production" is
        # treated as test, so a typo can never start placing real orders.
        # Deliberately no optional fields. The dealer enters their FTP login and nothing else.
        #
        # edi_sender_id (their ISA06/GS02, which Alluvia assigns) and edi_environment are set by
        # us with `manage.py set_rough_country_edi_identity`, not through this form: a dealer
        # cannot know the first, has no reason to touch the second, and the front end renders
        # every order-credential field as a masked password box, which is the worst possible
        # input for an identifier someone is transcribing out of an email.
        #
        # Because these keys are not listed here the connection API rejects them, which is the
        # intent -- but note it does NOT clear them: _merge_namespace_credentials only touches
        # keys present in the patch, so a dealer updating their password keeps their sender id.
        # NO email-channel ordering. Rough Country told us (Oct 2026) that emailing a rep is not
        # a supported way to place orders with them any more -- EDI is the only channel. The
        # absence of these two keys is what withdraws the option: it removes the form in the UI
        # AND stops orders.registry honouring the channel at all, so an account still set to
        # EMAIL fails visibly as "not configured" instead of quietly mailing a rep who cannot
        # act on it. See orders.registry.supports_email_ordering.
        "integration_time": "Data available within 1-2 hours",
        # Screenshots live in ``resources/uploads`` and are served from ``{_UPLOADS}`` — see the
        # matching note on Turn 14 above.
        "installation_instructions_html": (
            "<p><strong>Rough Country</strong> connects through your <strong>jobber feed URL</strong> &mdash; a "
            "private link to your dealer catalog and pricing. The URL works as your password, so don't share "
            "it.</p>"

            "<p><strong>1. Open your downloads page</strong></p>"
            "<p>Sign in at <a href=\"https://roughcountry.com/account/downloads\" target=\"_blank\" "
            "rel=\"noopener noreferrer\">roughcountry.com/account/downloads</a>. The top-left banner should read "
            "<strong>VIEWING ROUGHCOUNTRY.COM DEALER SITE</strong>. If it doesn't, you're on the retail site.</p>"

            "<p><strong>2. Copy the JOBBER link</strong></p>"
            "<p>Under <strong>PRODUCT FEEDS</strong>, right-click <strong>DOWNLOAD</strong> on the "
            "<strong>JOBBER</strong> card and choose <strong>Copy Link Address</strong> "
            "(<strong>Copy Link</strong> in Firefox/Safari). Don't click <strong>DOWNLOAD</strong> itself, and "
            "don't use the Inventory, ACES or PIES cards. The link looks like "
            "<code>https://feeds.roughcountry.com/jobber_xxxxx.xlsx</code>.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/rough_country_step2_copy_jobber_link.png\" "
            "alt=\"Rough Country downloads page with the right-click menu open on the JOBBER card and Copy Link "
            "Address highlighted\" style=\"max-width:100%;height:auto;\" /></p>"

            "<p><strong>3. Paste it below</strong></p>"
            "<p>Paste the link into <strong>Feed URL</strong> and click <strong>Save feed credentials</strong>. "
            "The card will show <strong>Feed Connected</strong>.</p>"

            "<p><strong>Ordering</strong></p>"
            "<p>Orders go through Rough Country's EDI, which Alluvia runs for them. Rough Country approves "
            "your request and Alluvia issues your login, so one email to both gets it done in a single pass. "
            "You need an active Rough Country dealer account with jobber pricing; EDI isn't available on "
            "retail accounts.</p>"
            "<p><strong>1. Email Rough Country and Alluvia</strong></p>"
            "<p>Send the message below to all three of these, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            "<ul>"
            "<li>Your Rough Country contact (sales rep or customer service)</li>"
            "<li><a href=\"mailto:" + ROUGH_COUNTRY_EDI_CONTACT_EMAIL + "\">" + ROUGH_COUNTRY_EDI_CONTACT_EMAIL
            + "</a> (" + ROUGH_COUNTRY_EDI_CONTACT_NAME + ", EDI at Rough Country)</li>"
            "<li><a href=\"mailto:" + ALLUVIA_EDI_CONTACT_EMAIL + "\">" + ALLUVIA_EDI_CONTACT_EMAIL
            + "</a> (" + ALLUVIA_EDI_CONTACT_NAME + ", Alluvia EDI team)</li>"
            "</ul>"
            + _CALLOUT_OPEN
            + "<p>Hi all,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, "
            "and would like to enable EDI ordering on our Rough Country account "
            "<strong>[your account number]</strong>.</p>"
            "<p>Once Rough Country approves, could Alluvia please:</p>"
            "<p>1. Send us the FTP login and our EDI trading-partner ID<br />"
            "2. Allowlist AfterMarketScout's IP address: <code>" + ROUGH_COUNTRY_EDI_ALLOWLIST_IP + "</code></p>"
            "<p>I've copied AfterMarketScout support (support@aftermarketscout.com), who will handle the "
            "technical setup.</p>"
            "<p>Thanks,<br />[your name]</p>"
            + "</div>"
            "<p><strong>2. Add an ordering account</strong></p>"
            "<p>When Alluvia sends your <strong>FTP username</strong> and <strong>FTP password</strong>, click "
            "<strong>+ Add account</strong> under <strong>Ordering</strong>, enter a label and both values, and "
            "click <strong>Add Account</strong>. Leave the other fields blank. We'll configure the EDI ID and "
            "allowlist from the email thread.</p>"
            "<p>Ordering is live as soon as you save, so the orders you place are real. To test the round trip, "
            "place a small order first.</p>"
            "<p><strong>What to expect</strong></p>"
            "<ul>"
            "<li><strong>Status:</strong> orders show <strong>Submitted</strong> once delivered to Rough "
            "Country, then <strong>Confirmed</strong> when they acknowledge, usually within a few hours.</li>"
            "<li><strong>Freight and tracking:</strong> freight is priced on the invoice after shipping, and "
            "tracking arrives with the shipment notice.</li>"
            "<li><strong>Final price:</strong> the invoice is what you're charged. Prices shown at order time "
            "are estimates.</li>"
            "<li><strong>Cancellations:</strong> call Rough Country customer service. Orders can't be "
            "cancelled through AfterMarketScout.</li>"
            "</ul>"
            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>No JOBBER card?</strong> Jobber pricing may not be enabled on your account. Ask your "
            "Rough Country rep.</li>"
            "<li><strong>More than one account?</strong> Each account has its own feed URL, EDI ID and FTP "
            "login. Repeat the feed steps and send an ordering request for each, and never share one login "
            "across accounts.</li>"
            "<li><strong>Ordering fails straight away?</strong> It's almost always the IP allowlist. Ask "
            "Alluvia to confirm they have <code>" + ROUGH_COUNTRY_EDI_ALLOWLIST_IP + "</code>.</li>"
            "<li><strong>Order stuck on Submitted for a day, or not shipping?</strong> Email "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> and we'll chase "
            "it.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.QUADRATEC,
        "name": "Quadratec",
        "description": "Access catalog, per-company pricing, and inventory from Quadratec via two downloadable feeds.",
        "icon_url": "https://api.aftermarketscout.com/uploads/quadratec_logo.png",
        "category": "Distributors",
        # TEMPORARY: collecting the Quadratec wholesale portal login (email + password) instead of
        # the two feed URLs. To revert, restore [QUADRATEC_CREDENTIALS_CATALOG_FEED_URL,
        # QUADRATEC_CREDENTIALS_PRICING_FEED_URL] as the required fields and the original
        # installation_instructions_html (see git history of this block).
        "connection_required_fields": ["email", "password"],
        # Email-channel ordering — Quadratec has no order API of its own (same pattern as Rough
        # Country / Vossen), so this is the only way to place orders through AfterMarketScout for it.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>Quadratec</strong> pricing and inventory are tied to your dealer account on the "
            "Quadratec wholesale portal.</p>"
            "<ol>"
            "<li>Enter the <strong>email</strong> and <strong>password</strong> you use to sign in at "
            "<a href=\"https://www.quadratecwholesale.com/customer/account/login\">"
            "quadratecwholesale.com</a>.</li>"
            "<li>Save the connection.</li>"
            "</ol>"
            "<p><strong>Optional: place orders through AfterMarketScout</strong></p>"
            "<p>Quadratec has no ordering API — orders are emailed to your Quadratec rep as a PDF "
            "purchase order instead. Enter your rep's <strong>email</strong> below (and an optional "
            "internal <strong>CC</strong> address) and save. You can skip it if you don't plan to place "
            "orders through AfterMarketScout.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.WHEELPROS,
        "name": "Wheel Pros",
        "description": (
            "Access wheels, tires, and accessories catalog, inventory, and pricing from Wheel Pros — "
            "catalog and MSRP sync automatically, you just pick how your cost is calculated."
        ),
        "icon_url": "https://api.aftermarketscout.com/uploads/wheel_pros_logo.png",
        "category": "Distributors",
        # Catalog, inventory, and MSRP/MAP are shared/account-agnostic (one connection, already
        # SFTP-fed -- see services/wheelpros.py:fetch_and_save_wheelpros) and never require
        # anything from an individual company. Only COST is per-company, and a company picks
        # ONE of two ways to get it -- see "feed_connection_modes" below. "pricing_mode" is the
        # only field required unconditionally; which other fields are actually required depends
        # on its value, enforced by _validate_wheelpros_connection, not by this list (same
        # required=[]-plus-custom-validator pattern Meyer/Tri-State already use).
        "connection_required_fields": ["pricing_mode"],
        "connection_optional_fields": [
            "wheel_markup", "tire_markup", "accessories_markup",
            "api_username", "api_password",
            # No longer read by either pricing mode (catalog/MSRP come from the shared primary
            # connection, not a per-company SFTP login) -- kept only so a connection credentialed
            # before this shipped keeps redacting/displaying correctly, never shown on a new one.
            "sftp_user", "sftp_password", "sftp_path",
        ],
        # Two mutually exclusive ways a company can be priced; the FE renders one form at a time
        # based on the company's choice, submitting "pricing_mode" plus that mode's own fields
        # under "feed". See _validate_wheelpros_connection and
        # services/wheelpros.py:sync_wheelpros_company_pricing_for_company_provider for how each
        # mode is actually validated/synced.
        "feed_connection_modes": [
            {
                "mode": "markup",
                "label": "Estimate cost from your markup % off MSRP",
                "required": ["pricing_mode", "wheel_markup", "tire_markup", "accessories_markup"],
                "optional": [],
            },
            {
                "mode": "api",
                "label": "WheelPros Pricing API (real dealer cost, no markup to guess)",
                "required": ["pricing_mode", "api_username", "api_password"],
                "optional": [],
            },
        ],
        # Order-placement credentials (Wheel Pros Orders API, https://api.wheelpros.com) — a
        # completely separate REST API/login from the SFTP feed above. "username"/"password" are
        # the Product Data Portal account credentials, exchanged for a short-lived (1hr) Bearer
        # token via POST /auth/v1/authorize; the adapter re-authenticates as needed rather than
        # storing the token itself. No separate customer/dealer number is needed here — the
        # Orders API auto-populates it from the authenticated account (the "customer" query param
        # only exists to override that for Wheel Pros' own internal service accounts, which
        # doesn't apply to a dealer connection). Optional: a company can connect the SFTP feed
        # without ever filling these in; order placement simply stays unavailable until they do.
        "order_connection_required_fields": ["username", "password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        # Screenshots live in ``resources/uploads`` and are served from ``{_UPLOADS}`` — see the
        # matching note on Turn 14 above.
        "installation_instructions_html": (
            "<p><strong>Wheel Pros</strong> catalog, inventory and MSRP sync automatically. You only "
            "need to set up two things: your cost and ordering. Both use your Wheel Pros Product Data "
            "Portal login.</p>"

            "<p><strong>1. Register for the Product Data Portal</strong></p>"
            "<p>Skip this if you already sign in at <code>data.wheelpros.com</code>. Otherwise, register "
            "at <a href=\"https://data.wheelpros.com/auth/register\" target=\"_blank\" "
            "rel=\"noopener noreferrer\">data.wheelpros.com/auth/register</a> with your Wheel Pros dealer "
            "account.</p>"

            "<p><strong>2. Email Wheel Pros</strong></p>"
            "<p>Pricing and ordering access are approved by different Wheel Pros teams, so send the "
            "message below to both your Wheel Pros Sales Rep and "
            "<a href=\"mailto:data@wheelpros.com\">data@wheelpros.com</a>, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering "
            "platform, and have registered on data.wheelpros.com for our Wheel Pros account [your account "
            "number]. Could you please grant us access to:</p>"
            "<ol>"
            "<li>The Pricing API, for our dealer cost</li>"
            "<li>The Orders API, for placing orders</li>"
            "</ol>"
            "<p>I&rsquo;ve copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case "
            "you have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>3. Set your cost</strong></p>"
            "<p>Choose how AfterMarketScout works out your cost:</p>"
            "<ul>"
            "<li><strong>Pricing API (recommended)</strong>: your exact dealer cost for each part, "
            "straight from Wheel Pros. Once access is approved, select <strong>Pricing API</strong> and "
            "enter your portal username and password.</li>"
            "<li><strong>Markup %</strong>: an estimate you can use straight away. Select "
            "<strong>Markup %</strong> and enter your discount off MSRP (0&ndash;100) for wheels, tires "
            "and accessories, using <code>0</code> for none. For example, 30 means your cost is "
            "MSRP &times; 0.70.</li>"
            "</ul>"
            "<p>Click <strong>Save</strong>. You can start on Markup % and switch to Pricing API once "
            "it&rsquo;s approved.</p>"

            "<p><strong>4. Add an ordering account</strong></p>"
            "<p>When <a href=\"mailto:data@wheelpros.com\">data@wheelpros.com</a> confirms Orders API "
            "access, click <strong>+ Add account</strong> under <strong>Ordering</strong>. Enter a label "
            "(e.g. &ldquo;Primary&rdquo;) and your username and password from that welcome email, then "
            "click <strong>Add Account</strong>. The card will show <strong>Ordering Connected</strong>.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Pricing API says access denied?</strong> Pricing and ordering access are "
            "approved separately. Check that Wheel Pros confirmed Pricing API access specifically.</li>"
            "<li><strong>Orders fail?</strong> Check that you received the Orders API welcome email from "
            "<a href=\"mailto:data@wheelpros.com\">data@wheelpros.com</a>.</li>"
            "<li><strong>Can&rsquo;t register?</strong> You need an active Wheel Pros dealer account. Ask "
            "your sales rep to open one.</li>"
            "<li><strong>More than one Wheel Pros account?</strong> Repeat these steps for each "
            "brick-and-mortar, drop-ship or location account.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.MEYER,
        "name": "Meyer",
        "description": "Access Meyer catalog, inventory, and pricing from AfterMarketScout's SFTP relay.",
        "icon_url": "https://api.aftermarketscout.com/uploads/meyer_logo.png",
        "category": "Distributors",
        "connection_required_fields": [],
        "connection_optional_fields": [],
        "relay_provisioned": True,
        "relay_credential_fields": ("sftp_user", "sftp_password"),
        # Order-placement credentials (Meyer REST API, https://meyerapi.meyerdistributing.com) —
        # entirely separate from the SFTP relay feed above. "api_key" is a static key issued
        # directly by a Meyer rep — per Meyer's own docs, a company issued a static key never
        # needs to call the username/password Authentication exchange at all, so we don't
        # either; it's sent as-is in every call's Authorization header. "customer_number" is
        # required on every order call (CreateOrder, CancelOrder, and most read calls) as a
        # separate account identifier from the key itself. Optional: a company can connect the
        # feed without ever filling these in; order placement simply stays unavailable until
        # they do.
        "order_connection_required_fields": ["api_key", "customer_number"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        # Not "within 1-2 hours" like the API-credential providers: nothing arrives until the
        # dealer's rep sets up delivery to the relay folder, which is out of our hands and takes
        # days in practice. Processing after the first drop is quick, but that is not what a
        # dealer reading this is asking. Kept in step with the "can take a few days" line in the
        # instructions below — change the two together.
        "integration_time": "Data available after Meyer's first delivery, typically a few days",
        # {{SFTP_USER}}/{{SFTP_PASSWORD}} are substituted per company by
        # _render_relay_instructions_html (src/api/services/integrations.py) — they must stay
        # verbatim here, including inside the sample email below.
        "installation_instructions_html": (
            "<p><strong>Meyer</strong> works differently: there are no feed credentials to enter. We've already "
            "created a private SFTP folder for your company, and Meyer delivers your catalog, pricing and "
            "inventory files to it. You also need a Meyer <strong>API key</strong> and your <strong>customer "
            "number</strong>. One email to your Meyer rep covers both.</p>"

            "<p><strong>1. Email your Meyer rep</strong></p>"
            "<p>Copy the message below and send it to your Meyer account rep, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC. The "
            "connection details are unique to your company and already filled in. Keep them private, because "
            "anyone who has them can write to your feed folder.</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things set up for our Meyer account:</p>"
            "<p><strong>1. SFTP feed delivery.</strong> Please deliver our pricing and inventory files to "
            "AfterMarketScout's server:</p>"
            "<p>"
            "Host: <code>5.161.121.143</code><br />"
            "Port: <code>22</code><br />"
            "Username: <code>{{SFTP_USER}}</code><br />"
            "Password: <code>{{SFTP_PASSWORD}}</code><br />"
            "Folder: <code>uploads</code>"
            "</p>"
            "<p><strong>2. API access.</strong> Please issue an API key for our account and confirm our Meyer "
            "customer number.</p>"
            "<p>I've copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Click Connect</strong></p>"
            "<p>AfterMarketScout starts watching your folder. Data appears after Meyer's first delivery, which "
            "can take a few days depending on your rep.</p>"

            "<p><strong>3. Add an ordering account</strong></p>"
            "<p>When your rep sends your API key and customer number, click <strong>+ Add account</strong> under "
            "<strong>Ordering</strong> below. Enter both values and click <strong>Save</strong>.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>No files after a few days?</strong> Ask your rep to confirm the host, that the files "
            "are going to the <code>uploads</code> folder, and that they're named <code>Meyer Pricing.csv</code> "
            "and <code>Meyer Inventory.csv</code> exactly &mdash; we look for those names and won't see the "
            "feed under any other.</li>"
            "<li><strong>Feed works but the API key doesn't?</strong> The SFTP feed and API access are set up "
            "separately at Meyer. Check that your rep actually issued the key.</li>"
            "<li><strong>More than one Meyer account?</strong> Each account needs its own folder. Email "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> and we'll create "
            "another one.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.TRI_STATE,
        "name": "Tri-State",
        "description": "Access Tri-State catalog, inventory, and pricing from AfterMarketScout's SFTP relay.",
        "icon_url": "https://api.aftermarketscout.com/uploads/tristate.png",
        "category": "Distributors",
        "connection_required_fields": [],
        "connection_optional_fields": [],
        "relay_provisioned": True,
        "relay_credential_fields": ("sftp_user", "sftp_password"),
        # Two namespaces, same split Meyer draws. The FEED is the relay delivery above -- no
        # credentials for the dealer to type, because they are ours to issue. ORDER credentials
        # are the PACE Customer API pair (https://etristate.com/api): "app_id" and "api_key",
        # two static headers issued directly by a Tri-State rep with no token exchange (see
        # clients/tristate/client.py). That one pair is what the on-demand live-inventory
        # refresh and the per-company pricing sync authenticate with, and what order placement
        # will use once Tri-State grants the ACL for it. Optional: a company can run the feed
        # without ever entering it and loses only the live per-item calls.
        "order_connection_required_fields": ["app_id", "api_key"],
        # Email-channel ordering -- see the matching note on Turn 14 above. Today this is the
        # only ordering channel Tri-State actually has: PACE's submit_purchase_order answers
        # 403 for our App-Id (confirmed live 2026-10-15), so TRI_STATE is deliberately not in
        # src/integrations/orders/registry.py yet.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        # Was "within 1-2 hours" while this was a pure API integration. Now that the catalog
        # arrives as a relay delivery, nothing shows up until Tri-State's rep sets that up --
        # out of our hands, days in practice. Same reasoning as Meyer's; kept in step with the
        # "a few days" line in the instructions below, so change the two together.
        "integration_time": "Data available after Tri-State's first delivery, typically a few days",
        # {{SFTP_USER}}/{{SFTP_PASSWORD}} are substituted per company by
        # _render_relay_instructions_html -- see the matching note on Meyer above. They must
        # stay verbatim here, including inside the sample email below.
        "installation_instructions_html": (
            "<p><strong>Tri-State</strong> works in two halves, and you need both.</p>"
            "<p>The <strong>feed</strong> is a bulk delivery: Tri-State sends your catalog, pricing and "
            "inventory files to a private SFTP folder we've already created for your company. There are no "
            "feed credentials to enter &mdash; they're ours to issue, and they're already filled in below.</p>"
            "<p>The <strong>PACE API</strong> is how we ask Tri-State about one part at a time, which is what "
            "gives you live stock and your own account pricing on a part you're looking at. It needs an "
            "<strong>App-Id</strong> and <strong>Api-Key</strong> issued by Tri-State.</p>"
            "<p>One email to your rep covers both.</p>"

            "<p><strong>1. Email Tri-State</strong></p>"
            "<p>Copy the message below and send it to Mitch Sharp at "
            "<a href=\"mailto:mitch.sharp@etristate.com\">mitch.sharp@etristate.com</a>, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC so we can "
            "follow up if anything stalls. The connection details are unique to your company and already "
            "filled in. Keep them private, because anyone who has them can write to your feed folder.</p>"
            + _CALLOUT_OPEN +
            "<p>Hi Mitch,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things set up for our Tri-State account [your account number]:</p>"
            "<p><strong>1. SFTP feed delivery.</strong> Please deliver our catalog, pricing and inventory files "
            "to AfterMarketScout's server:</p>"
            "<p>"
            "Host: <code>5.161.121.143</code><br />"
            "Port: <code>22</code><br />"
            "Username: <code>{{SFTP_USER}}</code><br />"
            "Password: <code>{{SFTP_PASSWORD}}</code><br />"
            "Folder: <code>uploads</code>"
            "</p>"
            "<p><strong>2. PACE API access.</strong> Please issue an App-Id and Api-Key for our account with "
            "access to pricing, inventory and ordering, and allow connections from AfterMarketScout "
            "(IP <code>" + KEYSTONE_ALLOWLIST_IP + "</code>).</p>"
            "<p>I've copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Click Connect</strong></p>"
            "<p>AfterMarketScout starts watching your folder straight away. Your connection sits at "
            "<strong>Waiting</strong> until Tri-State's first delivery actually lands, which can take a few "
            "days depending on your rep &mdash; that part is in their hands, not ours.</p>"

            "<p><strong>3. Add your App-Id and Api-Key</strong></p>"
            "<p>When Mitch sends them, click <strong>+ Add account</strong> under <strong>Ordering</strong> "
            "below, enter both values and click <strong>Save</strong>. We check them against Tri-State while "
            "you wait, so you'll know immediately whether they work rather than finding out later.</p>"
            "<p>Don't wait on the feed to do this. Live stock checks on a part work the moment the pair is "
            "saved, and your account pricing fills in on the next sync after that.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>No files after a few days?</strong> Ask your rep to confirm the host, the username, "
            "and that the files are going to the <code>uploads</code> folder.</li>"
            "<li><strong>Your rep says they've sent it, but this still shows Waiting?</strong> Email "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>. We can see "
            "what's landed in your folder and what it's called, and we set things up from there &mdash; "
            "nothing more for you to do.</li>"
            "<li><strong>Feed works but the API key doesn't?</strong> The SFTP delivery and PACE API access "
            "are set up separately at Tri-State. Check that your rep actually issued the key, that it's a "
            "production key rather than a test one, and that the IP <code>"
            + KEYSTONE_ALLOWLIST_IP +
            "</code> was allowed.</li>"
            "<li><strong>More than one Tri-State account?</strong> Each account needs its own folder and its "
            "own App-Id and Api-Key. Email "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> and we'll "
            "create another one.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.ATECH,
        "name": "A-Tech",
        "description": "Access A-Tech catalog, inventory, and pricing from AfterMarketScout's SFTP relay.",
        "icon_url": "https://api.aftermarketscout.com/uploads/atech_logo.png",
        "category": "Distributors",
        "connection_required_fields": [],
        "connection_optional_fields": [],
        "relay_provisioned": True,
        "relay_credential_fields": ("sftp_user", "sftp_password"),
        # Nothing arrives until the rep sets up delivery to the relay folder — out of our hands,
        # days in practice. Same reasoning as Meyer's; kept in step with the "a few days" line
        # in the instructions below.
        "integration_time": "Data available after A-Tech's first delivery, typically a few days",
        # {{SFTP_USER}}/{{SFTP_PASSWORD}} are substituted per company by
        # _render_relay_instructions_html — see the matching note on Meyer above.
        "installation_instructions_html": (
            "<p><strong>A-Tech</strong> works differently: there are no feed credentials to enter. We've "
            "already created a private SFTP folder for your company, and A-Tech delivers one combined file to "
            "it that updates your catalog, inventory and pricing together. A-Tech has no ordering API, so "
            "orders go to your rep as a PDF purchase order by email. One email to your rep sets up both.</p>"

            "<p><strong>1. Email your A-Tech rep</strong></p>"
            "<p>Copy the message below and send it to your A-Tech rep, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC. The "
            "connection details are unique to your company and already filled in. Keep them private, because "
            "anyone who has them can write to your feed folder.</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things set up for our A-Tech account:</p>"
            "<p><strong>1. SFTP feed delivery.</strong> Please deliver your standard combined catalog and "
            "pricing extract to AfterMarketScout's server:</p>"
            "<p>"
            "Host: <code>5.161.121.143</code><br />"
            "Port: <code>22</code><br />"
            "Username: <code>{{SFTP_USER}}</code><br />"
            "Password: <code>{{SFTP_PASSWORD}}</code><br />"
            "Folder: <code>uploads</code>"
            "</p>"
            "<p><strong>2. Purchase orders.</strong> Please confirm the email address we should send purchase "
            "orders to.</p>"
            "<p>I've copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Click Connect</strong></p>"
            "<p>AfterMarketScout starts watching your folder. Data appears after A-Tech's first delivery, "
            "which can take a few days depending on your rep.</p>"

            "<p><strong>3. Set up ordering</strong></p>"
            "<p>Enter the purchase-order email your rep confirmed below. You can also add an internal "
            "<strong>CC</strong> so your team gets a copy of every order. Click <strong>Save</strong>.</p>"
            "<p>Orders go out as PDF emails, so confirmations and tracking come back from your rep directly "
            "rather than into AfterMarketScout.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>No file after a few days?</strong> Ask your rep to confirm the host, that the file is "
            "going to the <code>uploads</code> folder, and that it's named <code>atechfile.txt</code> &mdash; "
            "we look for that name and won't see the feed under any other.</li>"
            "<li><strong>Prices look out of date?</strong> Pricing only updates when A-Tech sends a new file. "
            "Ask your rep for a fresh extract.</li>"
            "<li><strong>More than one A-Tech account?</strong> Each account needs its own folder. Email "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> and we'll create "
            "another one.</li>"
            "</ul>"
        ),
        # Email-channel ordering — A-Tech has no order API of its own; see the matching note on
        # Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
    },
    {
        "kind": enums.BrandProviderKind.DLG,
        "name": "DLG",
        "description": (
            "DLG emails the inventory file to your business address. Forward that email to AftermarketScout support so we can process it."
        ),
        "icon_url": "https://api.aftermarketscout.com/uploads/dlg_logo.png",
        "category": "Distributors",
        "connection_required_fields": [DLG_CREDENTIALS_EMAIL_FROM],
        "connection_optional_fields": [],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>DLG</strong> works differently from the other distributors: there's no direct "
            "connection. DLG emails your inventory file (CSV) to your business address &mdash; the one they "
            "already have on file &mdash; and you forward that message to AfterMarketScout. We match the "
            "forward to your account and load the inventory.</p>"
            "<p>Automated email ingestion is coming later. For now, the forward is how inventory updates reach "
            "your account.</p>"
            "<p>DLG has no ordering API. If you want to place orders through AfterMarketScout, they're sent to "
            "your rep as a PDF purchase order by email.</p>"

            "<p><strong>1. Tell us which address receives DLG's email</strong></p>"
            "<p>In the <strong>{email_from_key}</strong> field below, enter the exact address that receives "
            "DLG's inventory email, then save.</p>"
            "<p>This is how we tell which company a forwarded message belongs to, so it has to match what DLG "
            "actually sends to &mdash; not a personal alias, unless that alias is the address DLG targets. If "
            "you're unsure, check the <strong>To</strong> line on the last inventory email DLG sent you.</p>"

            "<p><strong>2. Forward the inventory email to us</strong></p>"
            "<p>When DLG's inventory email arrives, forward the message (or just the CSV attachment) to "
            "<a href=\"mailto:{dlg_fwd}\">{dlg_fwd}</a>. Do this each time DLG sends an update &mdash; inventory "
            "reflects the most recent file we've received.</p>"
            "<p><strong>Worth setting up once:</strong> most mail providers let you create a rule that forwards "
            "these automatically, so nobody has to remember. In Gmail it's <strong>Settings &rarr; Filters and "
            "Blocked Addresses</strong>; in Outlook it's <strong>Rules</strong>. Filter on DLG's sending address "
            "and forward to <a href=\"mailto:{dlg_fwd}\">{dlg_fwd}</a>. Your IT team can set this up in a couple "
            "of minutes, and it's the difference between inventory that stays current and inventory that goes "
            "stale when someone's on holiday.</p>"

            "<p><strong>3. Optional &mdash; place orders through AfterMarketScout</strong></p>"
            "<p>Skip this if you don't plan to send purchase orders from AfterMarketScout. DLG has no ordering "
            "API, so orders are emailed to your rep as a PDF purchase order instead.</p>"
            "<ol>"
            "<li>Enter your DLG rep's <strong>email</strong> address below.</li>"
            "<li>Optionally add an internal <strong>CC</strong> address so your own team receives a copy of "
            "every order.</li>"
            "<li>Click <strong>Save</strong>.</li>"
            "</ol>"
            "<p>Because orders arrive as email rather than through an API, confirmation and tracking come back "
            "from your rep directly, not automatically into AfterMarketScout.</p>"

            "<p><strong>Notes</strong></p>"
            "<ul>"
            "<li><strong>Inventory looks out of date.</strong> Check whether a DLG email has arrived since the "
            "last forward. If DLG has stopped sending, contact your DLG rep &mdash; the file originates on "
            "their side.</li>"
            "<li><strong>Not receiving DLG's emails at all.</strong> Ask your DLG rep to confirm which address "
            "they have on file, then make sure the <strong>{email_from_key}</strong> value above matches it.</li>"
            "<li><strong>Forwarded but nothing appeared.</strong> The forward must come from, or reference, the "
            "address saved in <strong>{email_from_key}</strong>. If it was sent from a different mailbox, we "
            "can't match it to your account.</li>"
            "<li><strong>Need help?</strong> Contact <a href=\"mailto:{dlg_fwd}\">{dlg_fwd}</a>.</li>"
            "</ul>"
        ).format(
            dlg_fwd=DLG_INVENTORY_FORWARD_TO_EMAIL,
            email_from_key=DLG_CREDENTIALS_EMAIL_FROM,
        ),
        # Email-channel ordering — DLG has no order API of its own; see the matching note on
        # Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
    },
    {
        "kind": enums.BrandProviderKind.SB,
        "name": "S&B Filters",
        "description": (
            "S&B and JLT catalog, dealer pricing, fitment and imagery from S&B's shared dealer "
            "workbooks. Live inventory arrives by email."
        ),
        "icon_url": "https://api.aftermarketscout.com/uploads/sb_logo.png",
        "category": "Distributors",
        # Nothing to paste: the catalog, pricing and fitment workbooks are the same files for
        # every S&B dealer and their URLs live in src.constants. The only per-company input is
        # which dealer price level this company is on, which is optional and defaults to Level 1
        # (see SB_DEFAULT_PRICING_LEVEL) — so a connection with an empty form is valid and still
        # gets a complete catalog.
        "connection_required_fields": [],
        "connection_optional_fields": [
            SB_CREDENTIALS_PRICING_LEVEL,
            SB_CREDENTIALS_PRICE_REGION,
        ],
        # Relay-provisioned for the live-inventory file only — see the instructions below. The
        # catalog does not depend on it, but the connection's feed status does (it is the one
        # per-company delivery we can actually check for).
        "relay_provisioned": True,
        "relay_credential_fields": ("sftp_user", "sftp_password"),
        "integration_time": "Catalog available immediately; live inventory within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>S&amp;B Filters</strong> connects differently from most distributors. S&amp;B "
            "maintain their catalog, dealer pricing, vehicle fitment and product imagery in two "
            "workbooks shared with their whole dealer network, and AfterMarketScout reads those "
            "directly &mdash; so there are no credentials to enter and your S&amp;B and JLT catalog "
            "appears straight away.</p>"
            "<p>The one thing S&amp;B do not publish is stock. That comes by email, on request, and "
            "step 2 is how it reaches your account.</p>"

            "<p><strong>1. Confirm your dealer price level</strong></p>"
            "<p>S&amp;B publish two dealer price levels. <strong>Level 1</strong> is the standard "
            "dealer price; <strong>Level 2</strong> requires a minimum of $5,000 in annual purchases "
            "and is not retroactive. Pick yours in the <strong>{pricing_level_key}</strong> field "
            "below &mdash; if you leave it empty we use Level&nbsp;1, which is the safer default: it "
            "is the higher cost, so your margins are never overstated.</p>"
            "<p>Canadian dealers should also set <strong>{price_region_key}</strong> to "
            "<code>{region_ca}</code> so retail prices come from S&amp;B's Canadian column rather "
            "than the US one. Leave it empty for <code>{region_us}</code>.</p>"
            "<p>Not sure which level you're on? Ask your S&amp;B rep &mdash; it's on your dealer "
            "agreement.</p>"

            "<p><strong>2. Set up live inventory</strong></p>"
            "<p>S&amp;B send stock figures on request rather than publishing a feed, so this is a "
            "two-part setup: ask once, then forward automatically.</p>"
            "<ol>"
            "<li>Email <a href=\"mailto:{sb_email}\">{sb_email}</a> from your dealer address with "
            "<strong>{subject}</strong> in the subject line, and ask them to add you to their live "
            "inventory list.</li>"
            "<li>When their reply arrives, forward it &mdash; attachment included &mdash; to "
            "<a href=\"mailto:{sb_fwd}\">{sb_fwd}</a>.</li>"
            "<li>Then set up a rule so you never have to do it again: forward anything from S&amp;B "
            "with <strong>{subject}</strong> in the subject to "
            "<a href=\"mailto:{sb_fwd}\">{sb_fwd}</a>. In Gmail that's <strong>Settings &rarr; "
            "Filters and Blocked Addresses</strong>; in Outlook it's <strong>Rules</strong>. Your IT "
            "team can do this in a couple of minutes, and it's the difference between stock that "
            "stays current and stock that goes stale the week someone's on holiday.</li>"
            "</ol>"
            "<p>Your connection shows <strong>Waiting</strong> until the first file arrives. Pricing, "
            "fitment and product data are already live at that point &mdash; only stock quantities "
            "are waiting.</p>"

            "<p><strong>3. Optional &mdash; place orders through AfterMarketScout</strong></p>"
            "<p>Skip this if you don't plan to send purchase orders from AfterMarketScout. S&amp;B "
            "have no ordering API, so orders go to your rep as a PDF purchase order by email.</p>"
            "<ol>"
            "<li>Enter your S&amp;B rep's <strong>email</strong> address below.</li>"
            "<li>Optionally add an internal <strong>CC</strong> address so your own team receives a "
            "copy of every order.</li>"
            "<li>Click <strong>Save</strong>.</li>"
            "</ol>"
            "<p>Because orders arrive as email rather than through an API, confirmation and tracking "
            "come back from your rep directly, not automatically into AfterMarketScout.</p>"

            "<p><strong>Worth knowing</strong></p>"
            "<ul>"
            "<li><strong>Free freight.</strong> S&amp;B cover shipping on orders of $5,000 or more "
            "(tanks excluded) in the continental USA and many Canadian locations. Tanks ship free "
            "only in orders of 8 or more. Canadian dealers pay their own broker fees.</li>"
            "<li><strong>Stock shows nothing.</strong> Check whether an S&amp;B live inventory email "
            "has arrived and been forwarded since you connected. Everything else on the page works "
            "without it.</li>"
            "<li><strong>Prices look wrong.</strong> Check <strong>{pricing_level_key}</strong> above "
            "&mdash; a Level 2 dealer left on Level 1 sees costs that are too high, and the other way "
            "round understates them.</li>"
            "<li><strong>A part number is missing.</strong> The workbooks are S&amp;B's own; if a SKU "
            "isn't in them we don't see it. Ask your rep to have it added.</li>"
            "<li><strong>Need help?</strong> Contact "
            "<a href=\"mailto:{sb_fwd}\">{sb_fwd}</a>.</li>"
            "</ul>"
        ).format(
            sb_email=SB_INVENTORY_REQUEST_EMAIL,
            sb_fwd=SB_INVENTORY_FORWARD_TO_EMAIL,
            subject=SB_INVENTORY_REQUEST_SUBJECT,
            pricing_level_key=SB_CREDENTIALS_PRICING_LEVEL,
            price_region_key=SB_CREDENTIALS_PRICE_REGION,
            region_us=SB_PRICE_REGION_US,
            region_ca=SB_PRICE_REGION_CA,
        ),
        # Email-channel ordering — S&B have no order API of their own; see the matching note on
        # Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
    },
    {
        "kind": enums.BrandProviderKind.AUTOMATIC_DISTRIBUTORS,
        "name": "Automatic Distributors",
        "description": "Access inventory and pricing from Automatic Distributors via FTP.",
        "icon_url": "https://api.aftermarketscout.com/uploads/automatic_distributors_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["ftp_host", "ftp_port", "ftp_user", "ftp_password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>Automatic Distributors</strong> connects with an FTP login that your account manager "
            "creates on request. They have no ordering API, so orders go to your rep as a PDF purchase order "
            "by email. One email to your account manager sets up both.</p>"

            "<p><strong>1. Email your account manager</strong></p>"
            "<p>Send the message below to your Automatic Distributors account manager, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things for our Automatic Distributors account:</p>"
            "<ol>"
            "<li>FTP access. Please create an FTP account for our data feeds and send us the host, port, login "
            "and password.</li>"
            "<li>Purchase orders. Please confirm the email address we should send purchase orders to.</li>"
            "</ol>"
            "<p>I've copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"
            "<p>Already have an Automatic Distributors FTP login, such as one you use for their catalog? Use "
            "that one, and only ask for item 2.</p>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>Paste the <strong>FTP Host</strong>, <strong>Port</strong>, <strong>Login</strong> and "
            "<strong>Password</strong> into the <strong>Product feed</strong> fields below and click "
            "<strong>Save feed credentials</strong>. Paste rather than retype, because a stray space is the "
            "most common reason a connection fails. The card will show <strong>Feed Connected</strong>.</p>"

            "<p><strong>3. Set up ordering</strong></p>"
            "<p>Enter the purchase-order email your rep confirmed below. You can also add an internal "
            "<strong>CC</strong> so your team gets a copy of every order. Click <strong>Save</strong>.</p>"
            "<p>Orders go out as PDF emails, so confirmations and tracking come back from your rep directly "
            "rather than into AfterMarketScout.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Connection fails?</strong> Check the port with your account manager, then re-paste "
            "the login and password. If it still fails, contact "
            "<a href=\"mailto:custserv@autodist.com\">custserv@autodist.com</a>.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.CTP_DISTRIBUTORS,
        "name": "CTP Distributors",
        "description": "Access inventory and pricing from CTP Distributors via FTP relay.",
        "icon_url": "https://api.aftermarketscout.com/uploads/ctp_distributors_logo.png",
        "category": "Distributors",
        # Temporarily withheld from the catalog and the onboarding picker — delete this line to
        # bring it back. The entry itself stays in PROVIDER_CATALOG so credential validation,
        # syncing, and provider detail lookups keep working for anyone already connected; only the
        # two places that list connectable providers skip it (see visible_provider_catalog).
        "hidden": True,
        "connection_required_fields": [],
        "relay_provisioned": True,
        "relay_credential_fields": ("ftp_user", "ftp_password"),
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p>AfterMarketScout has already created a dedicated FTP account for your company. "
            "Share the details below with your CTP account representative and ask them to set up "
            "their feed to connect to <strong>our</strong> endpoint.</p>"
            "<p><strong>Endpoint for your CTP rep</strong></p>"
            "<ul>"
            "<li><strong>FTP:</strong> <code>5.161.121.143</code></li>"
            "<li><strong>Port:</strong> <code>22</code></li>"
            "<li><strong>Folder:</strong> <code>uploads</code></li>"
            "<li><strong>Username:</strong> <code>{{SFTP_USER}}</code></li>"
            "<li><strong>Password:</strong> <code>{{SFTP_PASSWORD}}</code></li>"
            "</ul>"
            "<p>No credentials to enter here &mdash; just click <strong>Connect</strong>. "
            "For assistance please contact: "
            "<a href=\"https://www.ctpdistributors.com/contact\" target=\"_blank\" rel=\"noopener noreferrer\">"
            "https://www.ctpdistributors.com/contact</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.CROWN_AUTOMOTIVE,
        "name": "Crown Automotive",
        "description": "Access Crown Automotive inventory and pricing via FTP relay.",
        "icon_url": "https://api.aftermarketscout.com/uploads/crown_automotive_logo.png",
        "category": "Distributors",
        # TEMPORARY: collecting the Crown dealer portal login (email + password) instead of the
        # SFTP relay. To revert, restore `"connection_required_fields": []`,
        # `"relay_provisioned": True`, `"relay_credential_fields": ("ftp_user", "ftp_password")` and
        # the original installation_instructions_html (see git history of this block).
        "connection_required_fields": ["email", "password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>Crown Automotive</strong> pricing and inventory are tied to your dealer account on the "
            "Crown dealer portal.</p>"
            "<ol>"
            "<li>Enter the <strong>email</strong> and <strong>password</strong> you use to sign in at "
            "<a href=\"https://www.crownautomotive.net/customer-login.html?Order=0&amp;CA=\">"
            "crownautomotive.net</a>.</li>"
            "<li>Save the connection.</li>"
            "</ol>"
            "<p><strong>Optional: place orders through AfterMarketScout</strong></p>"
            "<p>Orders go to your Crown rep as a PDF purchase order by email. Enter your rep's "
            "<strong>email</strong> below (and an optional internal <strong>CC</strong> address) and save.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.DIX_PERF_NORTH,
        "name": "DIX Perf North",
        "description": "Access DIX Performance North inventory and pricing via FTP relay.",
        "icon_url": "https://api.aftermarketscout.com/uploads/dix_perf_north_logo.png",
        "category": "Distributors",
        # Temporarily withheld from the catalog and onboarding picker — see the note on CTP
        # Distributors above. Delete this line to bring it back.
        "hidden": True,
        "connection_required_fields": [],
        "relay_provisioned": True,
        "relay_credential_fields": ("ftp_user", "ftp_password"),
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p>AfterMarketScout has already created a dedicated FTP account for your company. "
            "Share the details below with your DIX account representative so they can push your "
            "stock and pricing data to <strong>our</strong> endpoint.</p>"
            "<p><strong>Endpoint for your DIX rep</strong></p>"
            "<ul>"
            "<li><strong>FTP:</strong> <code>5.161.121.143</code></li>"
            "<li><strong>Port:</strong> <code>22</code></li>"
            "<li><strong>Folder:</strong> <code>uploads</code></li>"
            "<li><strong>Username:</strong> <code>{{SFTP_USER}}</code></li>"
            "<li><strong>Password:</strong> <code>{{SFTP_PASSWORD}}</code></li>"
            "</ul>"
            "<p>No credentials to enter here &mdash; just click <strong>Connect</strong>. "
            "For assistance contact: "
            "<a href=\"mailto:sp@dixperformancenorth.com\">sp@dixperformancenorth.com</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.ELITE_WHEEL,
        "name": "Elite Wheel",
        "description": "Access Elite Wheel & Tire inventory and pricing via SFTP, updated hourly.",
        "icon_url": "https://api.aftermarketscout.com/uploads/elite_wheel_logo.png",
        "category": "Distributors",
        "connection_required_fields": [
            ELITE_WHEEL_CREDENTIALS_SFTP_HOST,
            ELITE_WHEEL_CREDENTIALS_SFTP_PORT,
            ELITE_WHEEL_CREDENTIALS_SFTP_USER,
            ELITE_WHEEL_CREDENTIALS_SFTP_PASSWORD,
        ],
        # sftp_directory: only needed if Elite drops the workbook somewhere other than the account
        # home. public_share_id / public_share_url override the inventory-only public share the
        # shared catalog reads from (see ELITE_WHEEL_CREDENTIALS_* above).
        "connection_optional_fields": [
            ELITE_WHEEL_CREDENTIALS_SFTP_DIRECTORY,
            ELITE_WHEEL_CREDENTIALS_PUBLIC_SHARE_ID,
            ELITE_WHEEL_CREDENTIALS_PUBLIC_SHARE_URL,
        ],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>Elite Wheel &amp; Tire</strong>'s warehouse inventory is already in AfterMarketScout. "
            "Connecting adds your own dealer pricing, which Elite delivers over SFTP every hour. Orders go to "
            "your rep as a PDF purchase order by email.</p>"

            "<p><strong>1. Request SFTP access</strong></p>"
            "<p>Sign in at <a href=\"https://shop.ewwfl.com/\" target=\"_blank\" rel=\"noopener noreferrer\">"
            "shop.ewwfl.com</a> and open the <a href=\"https://shop.ewwfl.com/inventory-request-form/\" "
            "target=\"_blank\" rel=\"noopener noreferrer\">inventory request form</a>. No dealer account yet? "
            "<a href=\"https://shop.ewwfl.com/dealer-application/\" target=\"_blank\" "
            "rel=\"noopener noreferrer\">Apply here</a> first.</p>"
            "<p>Fill in your business details, and for these three fields choose:</p>"
            "<ul>"
            "<li><strong>Inventory Request Type:</strong> SFTP (updated hourly)</li>"
            "<li><strong>What products are being requested:</strong> Both, unless you only stock wheels or "
            "only tires</li>"
            "<li><strong>Location of products:</strong> All</li>"
            "</ul>"
            "<p>No assigned sales rep? Answer <strong>No</strong> and leave the name blank. Click "
            "<strong>Send</strong>.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/elite_wheel_step2_inventory_request_form.png\" "
            "alt=\"Elite inventory request form with SFTP selected\" style=\"max-width:100%;height:auto;\" /></p>"
            "<p>Then email <a href=\"mailto:it@ewwfl.com\">it@ewwfl.com</a>, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform. "
            "We've just submitted the inventory request form for SFTP access for our Elite account [your "
            "account number]. Could you please also:</p>"
            "<ol>"
            "<li>Allow connections from AfterMarketScout (IP <code>"
            + KEYSTONE_ALLOWLIST_IP +
            "</code>) for our account</li>"
            "<li>Confirm the email address we should send purchase orders to</li>"
            "</ol>"
            "<p>I've copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>When Elite emails your SFTP <strong>host</strong>, <strong>port</strong>, "
            "<strong>username</strong> and <strong>password</strong>, paste each into the "
            "<strong>Product feed</strong> fields below and click <strong>Save feed credentials</strong>. Paste "
            "rather than retype, because a stray space is the most common reason a connection fails.</p>"
            "<p>The card shows <strong>Feed Connected</strong>, and your pricing appears after the next hourly "
            "refresh.</p>"

            "<p><strong>3. Set up ordering</strong></p>"
            "<p>Enter the purchase-order email Elite confirmed below. You can also add an internal "
            "<strong>CC</strong> so your team gets a copy of every order. Click <strong>Save</strong>.</p>"
            "<p>Orders go out as PDF emails, so confirmations and tracking come back from your rep directly "
            "rather than into AfterMarketScout.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Picked Excel Sheet or API on the form by mistake?</strong> Email "
            "<a href=\"mailto:it@ewwfl.com\">it@ewwfl.com</a> and ask to switch the feed to SFTP. We can't "
            "read an emailed spreadsheet.</li>"
            "<li><strong>No reply?</strong> Follow up with <a href=\"mailto:it@ewwfl.com\">it@ewwfl.com</a>, "
            "using the business name you entered on the form.</li>"
            "<li><strong>Connection fails?</strong> Re-paste all four values. If it still fails, ask "
            "<a href=\"mailto:it@ewwfl.com\">it@ewwfl.com</a> to confirm the credentials are active and that "
            "the IP <code>"
            + KEYSTONE_ALLOWLIST_IP +
            "</code> is allowed.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.FASTCO,
        "name": "FastCo",
        "description": "Access FastCo inventory and pricing via FTP.",
        "icon_url": "https://api.aftermarketscout.com/uploads/fastco_logo.png",
        "category": "Distributors",
        # Temporarily withheld from the catalog and onboarding picker — see the note on CTP
        # Distributors above. Delete this line to bring it back.
        "hidden": True,
        "connection_required_fields": ["ftp_host", "ftp_port", "ftp_user", "ftp_password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>FastCo</strong> provides an FTP account for your product data. "
            "However, a request must be raised with your account manager before they will create it.</p>"
            "<ol>"
            "<li>Contact your FastCo account manager and request FTP access.</li>"
            "<li>Once you have the connection details, enter your <strong>FTP Host</strong>, "
            "<strong>FTP Port</strong>, <strong>FTP Login</strong>, and "
            "<strong>FTP Password</strong> below and save.</li>"
            "</ol>"
            "<p>For assistance contact: <a href=\"mailto:PYoshida@fastco.ca\">PYoshida@fastco.ca</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.GRANDWEST_ENTERPRISES,
        "name": "GrandWest Enterprises",
        "description": "Access GrandWest Enterprises inventory and pricing via account feed.",
        "icon_url": "https://api.aftermarketscout.com/uploads/grandwest_logo.png",
        "category": "Distributors",
        # Temporarily withheld from the catalog and onboarding picker — see the note on CTP
        # Distributors above. Delete this line to bring it back.
        "hidden": True,
        "connection_required_fields": ["account_number"],
        "connection_optional_fields": ["access_token", "token_secret"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>GrandWest Enterprises</strong> provides a data feed to keep your stock and pricing up to date.</p>"
            "<ol>"
            "<li>Contact your GrandWest sales representative and ask them for access.</li>"
            "<li>You should receive an <strong>Account Number</strong> — enter it below.</li>"
            "<li>If GrandWest also provides an <strong>Access Token</strong> and <strong>Token Secret</strong> "
            "for order tracking, enter those in the optional fields.</li>"
            "</ol>"
            "<p>For assistance contact: "
            "<a href=\"mailto:itsupport@grandwestauto.com\">itsupport@grandwestauto.com</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.HELMHOUSE,
        "name": "HelmHouse",
        "description": "Access Helmet House price and stock data via their shared FTP feed.",
        "icon_url": "https://api.aftermarketscout.com/uploads/helmet_house_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["ftp_user", "ftp_password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        # The login is a single shared credential (not issued per dealer), so it is NOT stored
        # here -- dealers get it from Helmet House and enter it themselves. Never hardcode the
        # username/password into this copy: it would commit a live credential to the repo and
        # surface it in the public catalog response.
        "installation_instructions_html": (
            "<p><strong>Helmet House</strong> publishes price and stock data with one shared FTP login for all "
            "dealers, so there's nothing to apply for.</p>"

            "<p><strong>1. Enter the FTP login</strong></p>"
            "<p>Paste the Helmet House FTP <strong>username</strong> and <strong>password</strong> into the "
            "fields below and click <strong>Save feed credentials</strong>. The card will show "
            "<strong>Feed Connected</strong>.</p>"
            "<p>Don't have the login? Email "
            "<a href=\"mailto:info@helmethouse.com\">info@helmethouse.com</a> and ask for the current FTP "
            "username and password.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Connection fails?</strong> Re-paste both values. If it still fails, the shared login "
            "may have changed without notice, so ask "
            "<a href=\"mailto:info@helmethouse.com\">info@helmethouse.com</a> for the current one.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.THIBAULT,
        "name": "Thibault",
        "description": "Access Thibault (Importations Thibault) inventory via their open FTP feed.",
        "icon_url": "https://api.aftermarketscout.com/uploads/thibault_logo.png",
        "category": "Distributors",
        # Temporarily withheld from the catalog and onboarding picker — see the note on CTP
        # Distributors above. Delete this line to bring it back.
        "hidden": True,
        "connection_required_fields": [],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>Thibault</strong> (Importations Thibault) FTP feed is already enabled for all dealers — "
            "no store-specific login credentials are required. Simply save the connection to activate it.</p>"
            "<p>For assistance contact: "
            "<a href=\"mailto:info@importationsthibault.com\">info@importationsthibault.com</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.MARCOR,
        "name": "Marcor",
        "description": "Access Marcor Automotive public inventory and pricing — no account required.",
        "icon_url": "https://api.aftermarketscout.com/uploads/marcor_logo.png",
        # Temporarily withheld from the catalog and onboarding picker — see the note on CTP
        # Distributors above. Delete this line to bring it back.
        "hidden": True,
        "category": "Distributors",
        "connection_required_fields": [],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>Marcor Automotive</strong> provides a public price and stock data feed — "
            "an account is not required. Simply save the connection to activate it.</p>"
            "<p>For assistance contact: "
            "<a href=\"mailto:sales@marcor.ca\">sales@marcor.ca</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.OVERLAND_VEHICLE_SYSTEMS,
        "name": "Overland Vehicle Systems",
        "description": "Access Overland Vehicle Systems inventory and pricing via FTP.",
        "icon_url": "https://api.aftermarketscout.com/uploads/overland_vehicle_systems_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["ftp_host", "ftp_port", "ftp_user", "ftp_password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>Overland Vehicle Systems</strong> provides the pricing file via FTP. "
            "A request must first be made with Overland Vehicle Systems to enable access.</p>"
            "<ol>"
            "<li>Contact Overland Vehicle Systems to request FTP access for your account.</li>"
            "<li>Once access is enabled, enter your <strong>FTP Host</strong>, <strong>FTP Port</strong>, "
            "<strong>FTP Login</strong>, and <strong>FTP Password</strong> below and save the connection.</li>"
            "</ol>"
            "<p>For assistance contact: "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.PARTS_AUTHORITY,
        "name": "Parts Authority",
        "description": "Access Parts Authority inventory and pricing via FTP.",
        "icon_url": "https://api.aftermarketscout.com/uploads/parts_authority_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["ftp_host", "ftp_port", "ftp_user", "ftp_password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>Parts Authority</strong> connects with an FTP login for your inventory and pricing. "
            "Orders go to your rep as a PDF purchase order by email. One email to Parts Authority sets up "
            "both.</p>"

            "<p><strong>1. Email Parts Authority</strong></p>"
            "<p>Send the message below to your account manager, or to "
            "<a href=\"mailto:contactus@partsauthority.com\">contactus@partsauthority.com</a>, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things for our Parts Authority account:</p>"
            "<ol>"
            "<li>FTP access. Please send us the FTP credentials for our inventory and pricing feed.</li>"
            "<li>Purchase orders. Please confirm the email address we should send purchase orders to.</li>"
            "</ol>"
            "<p>I've copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>Paste your <strong>FTP Login</strong> and <strong>Password</strong> into the <strong>Product "
            "feed</strong> fields below, and enter the host <code>ftp.panetny.com</code> and port "
            "<code>21</code> unless Parts Authority gave you different ones. Click <strong>Save feed "
            "credentials</strong>. The card will show <strong>Feed Connected</strong>.</p>"

            "<p><strong>3. Set up ordering</strong></p>"
            "<p>Enter the purchase-order email Parts Authority confirmed below. You can also add an internal "
            "<strong>CC</strong> so your team gets a copy of every order. Click <strong>Save</strong>.</p>"
            "<p>Orders go out as PDF emails, so confirmations and tracking come back from your rep directly "
            "rather than into AfterMarketScout.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Connection fails?</strong> Check the host and port against anything Parts Authority "
            "sent you, since some accounts use a different server. Then re-paste the login and password.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.PARTS_CANADA,
        "name": "Parts Canada",
        "description": "Access Parts Canada inventory and pricing via API access token.",
        "icon_url": "https://api.aftermarketscout.com/uploads/parts_canada_logo.png",
        "category": "Distributors",
        # Temporarily withheld from the catalog and onboarding picker — see the note on CTP
        # Distributors above. Delete this line to bring it back.
        "hidden": True,
        "connection_required_fields": ["access_token"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>Parts Canada</strong> provides API access using an access token. "
            "Accounts start in sandbox mode for development; once you are ready to go live, "
            "Parts Canada will activate your production access.</p>"
            "<ol>"
            "<li>Contact your Parts Canada representative to request your <strong>production access token</strong>, "
            "which is required to retrieve live stock and pricing.</li>"
            "<li>Enter the token in the <strong>Access Token</strong> field below and save.</li>"
            "</ol>"
            "<p>For assistance contact: "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.PARTS_UNLIMITED,
        "name": "Parts Unlimited",
        "description": "Access Parts Unlimited inventory and pricing via their API.",
        "icon_url": "https://api.aftermarketscout.com/uploads/parts_unlimited_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["api_key"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>Parts Unlimited</strong> provides inventory and pricing through their API at "
            "<code>api.parts-unlimited.com</code>. AfterMarketScout handles the connection &mdash; you only "
            "need to enter an API key.</p>"

            "<p><strong>1. Request an API key</strong></p>"
            "<p>Contact Parts Unlimited at "
            "<a href=\"mailto:AGelsinger@parts-unltd.com\">AGelsinger@parts-unltd.com</a>:</p>"
            + _CALLOUT_OPEN +
            "<p>Could you please issue an API key for our account so we can access inventory and pricing data? "
            "We're connecting it to our inventory system.</p>"
            "</div>"
            "<p>Include your Parts Unlimited account number so they can match the request to your account.</p>"

            "<p><strong>2. Enter your API key</strong></p>"
            "<ol>"
            "<li>Paste the <strong>API key</strong> into the field below.</li>"
            "<li>Click <strong>Save</strong>.</li>"
            "</ol>"
            "<p>Paste the key rather than retyping it &mdash; these are long strings, and a single wrong "
            "character or trailing space will fail validation.</p>"
            "<p>Once validated, this integration shows <strong>Feed Connected</strong>.</p>"

            "<p><strong>Notes</strong></p>"
            "<ul>"
            "<li><strong>Connection fails.</strong> Re-paste the key to rule out a stray space or a truncated "
            "copy. If it still fails, ask <a href=\"mailto:AGelsinger@parts-unltd.com\">AGelsinger@parts-unltd.com</a> "
            "to confirm the key is active for your account.</li>"
            "<li><strong>Key stopped working.</strong> API keys can be rotated or revoked. Request a new one and "
            "paste it here &mdash; nothing else needs changing.</li>"
            "<li><strong>Need help?</strong> Distributor: "
            "<a href=\"mailto:AGelsinger@parts-unltd.com\">AGelsinger@parts-unltd.com</a> &middot; "
            "AfterMarketScout: "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a></li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.PREMIER_PERFORMANCE,
        "name": "APG Wholesale (Premier)",
        "description": "Access APG Wholesale (Premier) inventory and pricing via FTP using your account credentials.",
        "icon_url": "https://api.aftermarketscout.com/uploads/apg_wholesale_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["ftp_user", "ftp_password"],
        # Order-placement credentials (Premier REST API, https://api.premierwd.com) — entirely
        # separate from the FTP catalog feed above. A single "api_key" (issued by a Premier
        # regional rep) is exchanged for a session token via GET /authenticate?apiKey=...; the
        # adapter re-authenticates as needed rather than storing the session token itself. No
        # separate customer/account number is needed — the API key alone identifies the account,
        # and backorder/dropship preferences are configured server-side against it by Premier.
        # Optional: a company can connect the FTP feed without ever filling this in; order
        # placement simply stays unavailable until they do.
        "order_connection_required_fields": ["api_key"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>APG Wholesale (Premier)</strong> uses two sets of credentials:</p>"
            "<ul>"
            "<li><strong>FTP login and password</strong> for your daily inventory and pricing feed</li>"
            "<li><strong>API key</strong> for live stock checks, orders and shipment tracking</li>"
            "</ul>"
            "<p>They come from different APG teams, so request both in one email in step 1.</p>"

            "<p><strong>1. Email APG</strong></p>"
            "<p>Send the message below to your regional APG (Premier) rep, with "
            "<a href=\"mailto:datateam@premierwd.com\">datateam@premierwd.com</a> and "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things set up for our APG account [your account number]:</p>"
            "<ol>"
            "<li>Data team: please set up FTP data feed access for our account and send us the FTP login and "
            "password.</li>"
            "<li>Sales: please issue an API key for the Premier Sales Orders API, so we can check stock on "
            "demand, place orders and track shipments.</li>"
            "</ol>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>When the data team sends your <strong>FTP Login</strong> and <strong>FTP Password</strong>, "
            "paste them into the <strong>Product feed</strong> fields below and click <strong>Save feed "
            "credentials</strong>. Paste rather than retype, because a stray space is the most common reason a "
            "connection fails.</p>"
            "<p>There's no host or port to enter &mdash; we connect to "
            "<code>datafeed.pppwd.com</code> on port <code>21</code> automatically.</p>"
            "<p>The card shows <strong>Feed Connected</strong>, and data arrives with the next daily "
            "refresh.</p>"

            "<p><strong>3. Add your API key</strong></p>"
            "<p>When your rep sends your API key, click <strong>+ Add account</strong> under "
            "<strong>Ordering</strong>. Enter a label (e.g. &ldquo;Primary&rdquo;) and the API key, then click "
            "<strong>Add Account</strong>. The card will show <strong>Ordering Connected</strong>.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Connection fails?</strong> Re-paste the login and password. If it still fails, ask "
            "<a href=\"mailto:datateam@premierwd.com\">datateam@premierwd.com</a> to confirm the credentials "
            "are active.</li>"
            "<li><strong>Stock checks or orders don't work?</strong> The FTP login and the API key are separate "
            "grants. Check that your rep actually issued the API key.</li>"
            "<li><strong>Pricing hasn't changed today?</strong> The feed refreshes once a day, so changes made "
            "during the day appear in the next update.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.SSF_IMPORTED_AUTO_PARTS,
        "name": "SSF Imported Auto Parts",
        "description": "Access SSF Imported Auto Parts inventory and pricing via SFTP.",
        "icon_url": "https://api.aftermarketscout.com/uploads/ssf_logo.png",
        "category": "Distributors",
        # Temporarily withheld from the catalog and onboarding picker — see the note on CTP
        # Distributors above. Delete this line to bring it back.
        "hidden": True,
        "connection_required_fields": ["account_number", "sftp_host", "sftp_port", "sftp_user", "sftp_password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>SSF Imported Auto Parts</strong> provides FTP accounts for stock and pricing data. "
            "SSF data is confidential and proprietary and may be used only to search for and purchase products.</p>"
            "<ol>"
            "<li>Contact your SSF representative to obtain your <strong>Account Number</strong>, "
            "<strong>SFTP Host</strong>, <strong>SFTP Port</strong>, "
            "<strong>SFTP Login</strong>, and <strong>SFTP Password</strong>.</li>"
            "<li>Enter all five fields below and save the connection.</li>"
            "</ol>"
            "<p>For assistance contact: "
            "<a href=\"mailto:info@ssfautoparts.com\">info@ssfautoparts.com</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.THE_WHEEL_GROUP,
        "name": "The Wheel Group",
        "description": "Access The Wheel Group's wheel catalog and pricing via AfterMarketScout's SFTP relay.",
        "icon_url": "https://api.aftermarketscout.com/uploads/the_wheel_group_logo.png",
        "category": "Distributors",
        "connection_required_fields": [],
        "relay_provisioned": True,
        "relay_credential_fields": ("ftp_user", "ftp_password"),
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        # Catalog is live the moment they connect (we read Wheel Group's published mastersheet),
        # but their own cost and stock wait on the rep setting up delivery to the relay folder —
        # out of our hands, days in practice. Kept in step with the "a few days" line in the
        # instructions below; change the two together.
        "integration_time": "Catalog available immediately; your pricing after their first delivery",
        # {{SFTP_USER}}/{{SFTP_PASSWORD}} are substituted per company by
        # _render_relay_instructions_html — see the matching note on Meyer above.
        "installation_instructions_html": (
            "<p><strong>The Wheel Group</strong> works differently: there are no feed credentials to enter. "
            "Their full wheel catalog, with specs, images, MSRP and MAP, is already in AfterMarketScout. "
            "Connecting adds your own dealer pricing and stock, which The Wheel Group delivers to a private "
            "SFTP folder we've created for your company. Orders go to your rep as a PDF purchase order by "
            "email. One email to your rep sets up both.</p>"

            "<p><strong>1. Email your Wheel Group rep</strong></p>"
            "<p>Copy the message below and send it to your account rep, or to "
            "<a href=\"mailto:prestonw@wheel-1.com\">prestonw@wheel-1.com</a>, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC. The "
            "connection details are unique to your company and already filled in. Keep them private, because "
            "anyone who has them can write to your feed folder.</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things set up for our Wheel Group account:</p>"
            "<p><strong>1. SFTP feed delivery.</strong> Please deliver our pricing and inventory files to "
            "AfterMarketScout's server:</p>"
            "<p>"
            "Host: <code>5.161.121.143</code><br />"
            "Port: <code>22</code><br />"
            "Username: <code>{{SFTP_USER}}</code><br />"
            "Password: <code>{{SFTP_PASSWORD}}</code><br />"
            "Folder: <code>uploads</code>"
            "</p>"
            "<p><strong>2. Purchase orders.</strong> Please confirm the email address we should send purchase "
            "orders to.</p>"
            "<p>I've copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Click Connect</strong></p>"
            "<p>AfterMarketScout starts watching your folder. The catalog with MSRP and MAP is available right "
            "away. Your cost and stock appear after The Wheel Group's first delivery, which can take a few days "
            "depending on your rep.</p>"

            "<p><strong>3. Set up ordering</strong></p>"
            "<p>Enter the purchase-order email your rep confirmed below. You can also add an internal "
            "<strong>CC</strong> so your team gets a copy of every order. Click <strong>Save</strong>.</p>"
            "<p>Orders go out as PDF emails, so confirmations and tracking come back from your rep directly "
            "rather than into AfterMarketScout.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>No files after a few days?</strong> Ask your rep to confirm the host and that the "
            "files are going to the <code>uploads</code> folder. Your catalog and list pricing keep working in "
            "the meantime.</li>"
            "<li><strong>More than one Wheel Group account?</strong> Each account needs its own folder. Email "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> and we'll create "
            "another one.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.THIBERT,
        "name": "Thibert",
        "description": "Access Thibert inventory and pricing via FTP.",
        "icon_url": "https://api.aftermarketscout.com/uploads/thibert_logo.png",
        "category": "Distributors",
        # Temporarily withheld from the catalog and onboarding picker — see the note on CTP
        # Distributors above. Delete this line to bring it back.
        "hidden": True,
        "connection_required_fields": ["ftp_host", "ftp_port", "ftp_user", "ftp_password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>Thibert</strong> provides an FTP account for your product data. "
            "However, a request must be raised with your account manager before they will create it.</p>"
            "<ol>"
            "<li>Contact your Thibert account manager to request FTP access.</li>"
            "<li>Once you have your credentials, enter your <strong>FTP Host</strong>, <strong>FTP Port</strong>, "
            "<strong>FTP Login</strong>, and <strong>FTP Password</strong> below and save.</li>"
            "</ol>"
            "<p>For assistance contact: "
            "<a href=\"mailto:infoecommerce@rthibert.com\">infoecommerce@rthibert.com</a>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.WESTERN_POWER_SPORTS,
        "name": "Western Power Sports",
        "description": "Access Western Power Sports inventory and pricing via their Data Depot API.",
        "icon_url": "https://api.aftermarketscout.com/uploads/wps_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["api_key"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>Western Power Sports (WPS)</strong> connects with an API token you generate yourself "
            "in WPS's Data Depot. One token covers your catalog, inventory and pricing.</p>"

            "<p><strong>1. Generate your API token</strong></p>"
            "<p>Sign in to the <a href=\"https://www.wps-inc.com/data-depot/v4/front\" target=\"_blank\" "
            "rel=\"noopener noreferrer\">WPS Data Depot</a> with your wpsorders.com login:</p>"
            "<ul>"
            "<li><strong>Dealer ID:</strong> with the letter in front, e.g. <code>D12345</code> or "
            "<code>S12345</code>. It is never <code>admin</code> or a person's name.</li>"
            "<li><strong>Password:</strong> your wpsorders password</li>"
            "</ul>"
            "<p>Then go to <strong>API Documentation</strong> &rarr; "
            "<a href=\"https://www.wps-inc.com/data-depot/v4/api/api-token\" target=\"_blank\" "
            "rel=\"noopener noreferrer\">API Token</a>, sign up for a token and copy it.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/wps_step1_api_token.png\" "
            "alt=\"WPS Data Depot API Token page with the issued token shown\" "
            "style=\"max-width:100%;height:auto;\" /></p>"
            "<p>No wpsorders login? Your WPS account manager can set one up.</p>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>Paste the token into the <strong>Product feed</strong> field below and click <strong>Save feed "
            "credentials</strong>. The card will show <strong>Feed Connected</strong>.</p>"

            "<p><strong>3. Set up ordering</strong></p>"
            "<p>WPS orders go to your rep as a PDF purchase order by email. Enter your rep's email below (and "
            "an optional internal <strong>CC</strong> so your team gets a copy of every order) and click "
            "<strong>Save</strong>.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Can't sign in?</strong> Use your Dealer ID with its letter prefix, not a "
            "username.</li>"
            "<li><strong>Connection fails?</strong> Re-paste the token, since the long string is easy to cut "
            "off when copying. If it still fails, ask "
            "<a href=\"mailto:webservices@wps-inc.com\">webservices@wps-inc.com</a> to confirm it's "
            "active.</li>"
            "<li><strong>Token stopped working?</strong> Tokens can be rotated or revoked. Generate a new one "
            "in the Data Depot and paste it in below.</li>"
            "</ul>"
        ),
    },
    # XDP was removed from the connectable catalog 2026-10-13 because it was listed as "no account
    # required" with nothing behind it -- no client, no fetch command, no confirmed data source --
    # and two companies (Trident Motorsports, Recon Overland & Off Road) had connected to it
    # anyway. Restored 2026-10-28, now that there is a real backend: see
    # integrations/services/xdp.py and clients/xdp/client.py.
    {
        "kind": enums.BrandProviderKind.XDP,
        "name": "XDP",
        "description": (
            "Access XDP's full catalog, pricing and vehicle fitment with no login — just set "
            "your markup."
        ),
        "icon_url": PROVIDER_IMAGE_URLS["XDP"],
        "category": "Distributors",
        # "markup" is the ONLY thing a company enters, and it is the cost basis for the whole
        # catalog: XDP exposes no wholesale number anywhere reachable, exactly like Thoroughbred.
        #
        # XDP's own brand additionally has a per-dealer CSV with real COST/MAP/IN-STOCK, and the
        # backend still reads it when a connection carries a "feed_url" (see
        # xdp.fetch_and_save_xdp_dealer_feed and XdpCompanyPricing.cost_source) -- but it is
        # deliberately NOT offered as a connect-flow field. It adds no catalog coverage (all 449
        # of its parts are already in the public index, matched on both sku and mpn), so asking
        # every dealer for a URL most of them do not have bought a second onboarding step for a
        # pricing refinement. Set it out-of-band on the connection that has one.
        "connection_required_fields": [XDP_CREDENTIALS_MARKUP],
        "connection_optional_fields": [],
        # XDP has no order API, so Email is the only ordering channel -- same shape as
        # AllPro/Rough Country/Thoroughbred.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available immediately — no account or approval needed",
        "installation_instructions_html": (
            "<p><strong>XDP</strong> publishes its catalog, prices and vehicle fitment publicly, "
            "so there's no account to set up and nothing to wait for.</p>"
            "<p><strong>Set your markup</strong></p>"
            "<p>Enter a <strong>markup percentage</strong> (0-100) off XDP's retail price and "
            "click <strong>Save</strong>. We compute your cost as "
            "<em>retail &times; (1 &minus; markup / 100)</em>. Catalog, pricing and fitment sync "
            "automatically after that.</p>"
            "<p><strong>Ordering</strong></p>"
            "<p>XDP has no ordering API, so orders go to your rep as a PDF purchase order by "
            "email. Enter the purchase-order email your XDP rep gave you, plus an optional "
            "internal <strong>CC</strong> so your team gets a copy of every order.</p>"
            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Markup rejected?</strong> It must be a number between 0 and 100 — enter "
            "the percentage only, with no &percnt; sign.</li>"
            "<li><strong>Cost looks like the retail price?</strong> That means no markup is saved "
            "yet. Enter one and save; pricing refreshes on the next sync.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.ATD,
        "name": "ATD",
        "description": "Connect to American Tire Distributors (ATD) Ship to Home API for inventory, pricing and ordering.",
        "icon_url": "https://api.aftermarketscout.com/uploads/atd_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["username", "password", "client_id", "location"],
        # API-channel ordering. Deliberately NOTHING required: ATD issues one credential set per
        # dealer and it covers the catalog feed and the SOAP order service alike, so
        # ATDOrderAdapter reads the feed namespace and there is nothing for a dealer to re-enter
        # (unlike Turn 14, whose Order API credentials are genuinely separate from its feed's).
        #
        # The optional location override exists because the order service takes a locationnumber
        # of its own, and a dealer who pulls catalog from one ATD DC may buy from another. Left
        # empty -- which is the normal case -- ordering uses the location from the feed
        # credentials above. It is also what makes an API order account creatable at all:
        # create_order_account refuses a provider whose API field lists are both empty.
        "order_connection_optional_fields": ["location"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>ATD (American Tire Distributors)</strong> connects through their Ship to Home API "
            "with four values: username, password, client ID and location code. The same set covers "
            "inventory, pricing, live quotes and orders, but ATD enables ordering separately, so request "
            "both in step 1.</p>"

            "<p><strong>1. Email ATD</strong></p>"
            "<p>Send the message below to your ATD rep, or to "
            "<a href=\"mailto:bmoyer@atd-us.com\">bmoyer@atd-us.com</a>, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            "<div style=\"border:1px solid rgba(127,127,127,0.3);border-radius:8px;padding:4px 16px;"
            "margin:16px 0;background:rgba(127,127,127,0.08);\">"
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, "
            "and need two things set up for our ATD account [your account number]:</p>"
            "<ol>"
            "<li>Ship to Home API credentials: username, password, client ID and location code</li>"
            "<li>ATDConnect order services enabled on that same API user, so we can place orders</li>"
            "</ol>"
            "<p>I&rsquo;ve copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"
            "<p>Already have API credentials? Ask only for item 2. ATD Online Customer Service is the team "
            "that enables it.</p>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>Paste all four values into the <strong>Product feed</strong> fields below and click "
            "<strong>Save feed credentials</strong>:</p>"
            "<ul>"
            "<li><strong>Username</strong> and <strong>Password</strong>: your ATD API login, not your ATD "
            "website login</li>"
            "<li><strong>Client ID</strong>: your ATD client identifier</li>"
            "<li><strong>Location</strong>: the code for the warehouse you buy from. It sets which stock and "
            "pricing you see.</li>"
            "</ul>"
            "<p>Paste rather than retype, because a stray space is the most common reason a connection fails. "
            "The card will show <strong>Feed Connected</strong>.</p>"

            "<p><strong>3. Turn on ordering</strong></p>"
            "<p>There&rsquo;s nothing new to enter, because ordering uses the same credentials. Leave "
            "<strong>Ordering location</strong> blank so orders go to the same warehouse as your catalog. "
            "Only fill it in if you order from a different ATD warehouse.</p>"
            "<p>Until ATD enables order services, quotes and orders show &ldquo;ATD has not enabled ordering "
            "on this account.&rdquo; Your feed keeps working in the meantime.</p>"

            "<p><strong>What to expect when ordering</strong></p>"
            "<ul>"
            "<li><strong>Quotes are live.</strong> Cost, FET, freight and estimated delivery come from ATD "
            "when you ask, not from the last feed sync.</li>"
            "<li><strong>ATD picks the shipping method.</strong> There&rsquo;s no shipping picker, because ATD "
            "routes each order itself.</li>"
            "<li><strong>One line can arrive in two shipments.</strong> ATD ships from whichever warehouses "
            "have stock, so part of a line may be backordered. Both parts show on the order.</li>"
            "<li><strong>You get invoice numbers, not invoices.</strong> ATD sends an invoice number per "
            "shipment, but no PDF, date or amount due.</li>"
            "<li><strong>Cancellations go through your rep.</strong> Placed orders can&rsquo;t be cancelled in "
            "AfterMarketScout.</li>"
            "</ul>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Connection fails?</strong> Re-paste each value, and check you haven&rsquo;t mixed up "
            "the client ID and the username. If it still fails, ask your ATD rep to confirm the credentials "
            "are active.</li>"
            "<li><strong>Stock or pricing looks wrong?</strong> Check the <strong>Location</strong> code. If "
            "it points to a different warehouse than the one you buy from, everything will look off even "
            "though the connection works.</li>"
            "<li><strong>&ldquo;Ordering not enabled&rdquo;?</strong> Ask your rep or ATD Online Customer "
            "Service to enable ATDConnect order services on your existing API user. No new credentials are "
            "needed.</li>"
            "<li><strong>Stock looks out of date on one product?</strong> Use the product&rsquo;s refresh "
            "action to get ATD&rsquo;s current availability. Ship-to-Home quantity isn&rsquo;t included in "
            "that check, so it updates with the next full sync.</li>"
            "<li><strong>More than one ATD location?</strong> Each location code has its own stock. Ask your "
            "ATD rep which code matches the warehouse you order from.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.VOSSEN,
        "name": "Vossen",
        "description": "Access Vossen wheel inventory and pricing via their AfterMarket CSV feed.",
        "icon_url": "https://api.aftermarketscout.com/uploads/vossen_logo.png",
        "category": "Distributors",
        "connection_required_fields": [VOSSEN_CREDENTIALS_FEED_URL, VOSSEN_CREDENTIALS_DISCOUNT_PERCENT],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>Vossen</strong> connects through a dealer feed URL &mdash; a private link to your "
            "inventory and list prices. The URL works as your password, so don't share it. The feed shows list "
            "price, not your cost, so you'll also enter your dealer discount. Orders go to your rep as a PDF "
            "purchase order by email. One email to your rep gets you everything you need.</p>"

            "<p><strong>1. Email your Vossen rep</strong></p>"
            "<p>Send the message below to your Vossen rep, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need a few details for our Vossen account:</p>"
            "<ol>"
            "<li>Our dealer inventory feed URL (AfterMarket.aspx)</li>"
            "<li>Our dealer discount off list price, as a percentage</li>"
            "<li>The email address we should send purchase orders to</li>"
            "</ol>"
            "<p>I've copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>Paste the full URL into <strong>{feed_url_key}</strong> below. It starts with "
            "<code>{host_prefix}</code> and ends in <code>AfterMarket.aspx</code>. Enter your discount off "
            "list (0&ndash;100) in <strong>{discount_key}</strong>: for example, 40 means a $1,000 wheel costs "
            "you $600. Click <strong>Save feed credentials</strong>. The card will show <strong>Feed "
            "Connected</strong>.</p>"

            "<p><strong>3. Set up ordering</strong></p>"
            "<p>Enter the purchase-order email your rep confirmed below. You can also add an internal "
            "<strong>CC</strong> so your team gets a copy of every order. Click <strong>Save</strong>.</p>"
            "<p>Orders go out as PDF emails, so confirmations and tracking come back from your rep directly "
            "rather than into AfterMarketScout.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Costs look wrong everywhere?</strong> It's almost always the discount. Enter the "
            "percent <em>off</em> list, not the percent you pay (40, not 60).</li>"
            "<li><strong>Your discount changed?</strong> Update <strong>{discount_key}</strong> and save. "
            "Costs recalculate automatically.</li>"
            "<li><strong>Feed stopped updating?</strong> Dealer links can be reissued. Ask your rep to confirm "
            "your URL is still active.</li>"
            "</ul>"
        ).format(
            host_prefix=VOSSEN_FEED_URL_HOST_PREFIX,
            feed_url_key=VOSSEN_CREDENTIALS_FEED_URL,
            discount_key=VOSSEN_CREDENTIALS_DISCOUNT_PERCENT,
        ),
        # Email-channel ordering — Vossen has no order API of its own; see the matching note on
        # Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
    },
    {
        "kind": enums.BrandProviderKind.TIRERACK,
        "name": "TireRack",
        "description": "Access TireRack tire pricing and inventory via their daily SFTP CSV feed.",
        "icon_url": "https://api.aftermarketscout.com/uploads/tirerack_logo.png",
        "category": "Distributors",
        "connection_required_fields": [
            TIRERACK_CREDENTIALS_SFTP_HOST,
            TIRERACK_CREDENTIALS_SFTP_PORT,
            TIRERACK_CREDENTIALS_SFTP_USER,
            TIRERACK_CREDENTIALS_SFTP_PASSWORD,
        ],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>Tire Rack</strong> posts a new pricing and inventory file to your dealer SFTP account "
            "every morning, and AfterMarketScout collects it from there. Tire Rack has no ordering API, so "
            "orders go to your rep as a PDF purchase order by email. One email to your rep sets up both.</p>"

            "<p><strong>1. Email your Tire Rack rep</strong></p>"
            "<p>Send the message below to your Tire Rack rep, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things for our Tire Rack account [your account number]:</p>"
            "<ol>"
            "<li>SFTP feed. Please send us the SFTP details for our dealer pricing and inventory feed: host, "
            "port, username and password.</li>"
            "<li>Purchase orders. Please confirm the email address we should send purchase orders to.</li>"
            "</ol>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>Paste the <strong>host</strong>, <strong>port</strong>, <strong>username</strong> and "
            "<strong>password</strong> into the <strong>Product feed</strong> fields below and click "
            "<strong>Save feed credentials</strong>. Paste rather than retype, because a stray space is the "
            "most common reason a connection fails.</p>"
            "<p>The card shows <strong>Feed Connected</strong>, and data arrives with the next morning's "
            "file.</p>"

            "<p><strong>3. Set up ordering</strong></p>"
            "<p>Enter the purchase-order email your rep confirmed below. You can also add an internal "
            "<strong>CC</strong> so your team gets a copy of every order. Click <strong>Save</strong>.</p>"
            "<p>Orders go out as PDF emails, so confirmations and tracking come back from your rep directly "
            "rather than into AfterMarketScout.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Connection fails?</strong> Check the port with your rep. It's usually <code>22</code>, "
            "but some accounts use a different one. Then re-paste the username and password.</li>"
            "<li><strong>Pricing hasn't changed today?</strong> The file arrives once each morning. If nothing "
            "new has come in for more than a day, ask your rep to confirm the file is still being "
            "generated.</li>"
            "<li><strong>More than one Tire Rack account?</strong> Each account has its own SFTP login and "
            "pricing. Connect each one separately.</li>"
            "</ul>"
        ),
        # Email-channel ordering — TireRack has no order API of its own; see the matching note
        # on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
    },
    {
        "kind": enums.BrandProviderKind.MOTOR_STATE_DISTRIBUTING,
        "name": "Motor State Distributing",
        "description": "Access Motor State Distributing inventory and pricing via their FTP feed, with live stock checks and ordering through their API.",
        "icon_url": "https://api.aftermarketscout.com/uploads/motor_state_logo.png",
        "category": "Distributors",
        "connection_required_fields": [
            MOTOR_STATE_CREDENTIALS_FTP_USER,
            MOTOR_STATE_CREDENTIALS_FTP_PASSWORD,
        ],
        "connection_optional_fields": [
            MOTOR_STATE_CREDENTIALS_CONTENT_FTP_USER,
            MOTOR_STATE_CREDENTIALS_CONTENT_FTP_PASSWORD,
        ],
        # API-channel ordering (stock check, shipping estimate, order placement, order status --
        # see src.integrations.orders.motorstate). One key, issued with the FTP login on the
        # same subscription, but a SEPARATE field: Motor State issues the key per dealer and
        # some accounts are approved with FTP credentials only, so it cannot be assumed present
        # just because the feed is connected.
        "order_connection_required_fields": [MOTOR_STATE_CREDENTIALS_API_KEY],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>Motor State Distributing</strong> connects with an FTP login for your "
            "inventory and pricing, and an API key for live stock checks and ordering. Both come "
            "from the same subscription.</p>"

            "<p><strong>1. Sign up for a subscription plan</strong></p>"
            "<p>Sign in at <a href=\"https://pgp.motorstate.com/\">pgp.motorstate.com</a> and go to "
            "<strong>Business Tools</strong> &rarr; "
            "<a href=\"https://pgp.motorstate.com/DataExport\">Subscription Plans</a>. Sign up for a "
            "plan; the Basic Plan is enough.</p>"
            "<p>Once Motor State approves it, they email you your FTP login and API key.</p>"
            "<p>No API key in the approval email? Email "
            "<a href=\"mailto:pgpsupport@motorstate.com\">pgpsupport@motorstate.com</a>, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering "
            "platform. Our subscription for Motor State account [your account number] was approved "
            "with FTP credentials only. Could you please also issue an API key, so we can check "
            "stock on demand and place orders?</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>Paste your FTP username (it looks like <code>123456@motorstateftp.com</code>) and "
            "password into the <strong>Product feed</strong> fields below and click <strong>Save feed "
            "credentials</strong>. The card will show <strong>Feed Connected</strong>.</p>"
            "<p>If Motor State gave you a separate login for product data (images, categories and "
            "descriptions), enter it in the content FTP fields too.</p>"

            "<p><strong>3. Add an ordering account</strong></p>"
            "<p>Click <strong>+ Add account</strong> under <strong>Ordering</strong>. Enter a label "
            "(e.g. &ldquo;Primary&rdquo;) and your API key, then click <strong>Add Account</strong>. "
            "The card will show <strong>Ordering Connected</strong>.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Connection fails?</strong> Check that the username includes "
            "<code>@motorstateftp.com</code>, then re-paste the password. If it still fails, ask "
            "<a href=\"mailto:pgpsupport@motorstate.com\">pgpsupport@motorstate.com</a> to confirm FTP "
            "access is active.</li>"
            "<li><strong>Connected but no data?</strong> Your login works, but Motor State hasn&rsquo;t "
            "set up a feed file yet. Ask pgpsupport to enable it.</li>"
            "<li><strong>Stock checks or orders don&rsquo;t work?</strong> Check that you received and "
            "entered an API key. If not, request one as in step 1.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.ALLPRO_DISTRIBUTING,
        "name": "AllPro Distributing",
        "description": "Access AllPro Distributing inventory and pricing via their FTP feed, and order through MyShipZone.",
        "icon_url": "https://api.aftermarketscout.com/uploads/allpro_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["username", "password"],
        # API-channel ordering, via AllPro's "Fulfillment Master" API (stock check, ordersend,
        # cancel, tracking, billing -- see src.integrations.orders.allpro).
        #
        # Its own username/password on purpose: AllPro issues a SEPARATE Fulfillment Master
        # account, and the FTP feed login above is rejected by that API outright (measured --
        # "Invalid username/password"). This is Turn 14's arrangement, not ATD's, where one
        # credential set covers everything.
        "order_connection_required_fields": ["username", "password"],
        # Email-channel ordering — see the matching note on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available within 1-2 days",
        "installation_instructions_html": (
            "<p><strong>AllPro Distributing</strong> connects with an FTP login for your inventory and "
            "pricing, and a MyShipZone login for live stock checks and orders. One email to AllPro covers "
            "both.</p>"

            "<p><strong>1. Email AllPro</strong></p>"
            "<p>Send the message below to "
            "<a href=\"mailto:Andrew.Avello@allprob2b.com\">Andrew.Avello@allprob2b.com</a>, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi Andrew,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering platform, and "
            "need two things set up for our AllPro account [your customer number]:</p>"
            "<ol>"
            "<li>FTP access. Please send us an FTP username and password for our inventory and pricing.</li>"
            "<li>MyShipZone access. Please add us to "
            "<a href=\"https://allpro.myshipzone.com/\">allpro.myshipzone.com</a> and send us the login, so "
            "we can place orders through AfterMarketScout.</li>"
            "</ol>"
            "<p>I&rsquo;ve copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in case you "
            "have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>Paste the FTP username and password into the <strong>Product feed</strong> fields below and "
            "click <strong>Save feed credentials</strong>. The card will show <strong>Feed "
            "Connected</strong>.</p>"

            "<p><strong>3. Add an ordering account</strong></p>"
            "<p>When Andrew sends your MyShipZone login, click <strong>+ Add account</strong> under "
            "<strong>Ordering</strong>. Enter a label (e.g. &ldquo;Primary&rdquo;) and your MyShipZone "
            "username and password, then click <strong>Add Account</strong>. The card will show "
            "<strong>Ordering Connected</strong>.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Feed connection fails?</strong> Re-paste the FTP password. If it still fails, ask "
            "Andrew to confirm your FTP access is active.</li>"
            "<li><strong>Orders fail?</strong> Sign in at "
            "<a href=\"https://allpro.myshipzone.com/\">allpro.myshipzone.com</a> with the same login to "
            "check it works, then re-paste it. If you can&rsquo;t sign in, ask Andrew to confirm your "
            "MyShipZone account is active.</li>"
            "<li><strong>More than one AllPro account?</strong> Each account has its own FTP and MyShipZone "
            "logins. Add a separate ordering account for each one.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.THOROUGHBRED_DIESEL,
        "name": "Thoroughbred Diesel",
        "description": (
            "Access Thoroughbred Diesel's public catalog, pricing, and fitment data — no login "
            "required, just set your markup."
        ),
        "icon_url": "https://api.aftermarketscout.com/uploads/thoroughbred_diesel_logo.png",
        "category": "Distributors",
        # Thoroughbred's catalog is public (no login of any kind) -- the only thing a company
        # supplies is their own markup off Thoroughbred's public retail price, since Thoroughbred
        # exposes no wholesale/dealer cost anywhere. See services/thoroughbred.py:
        # dealer_cost_from_retail and _validate_thoroughbred_markup_field in api/services/integrations.py.
        "connection_required_fields": ["markup"],
        "connection_optional_fields": [],
        # Thoroughbred has no order API of its own, so Email is the only ordering channel --
        # same shape as AllPro/Rough Country's fallback. See the matching note on AllPro above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
        "integration_time": "Data available immediately — no account or approval needed",
        "installation_instructions_html": (
            "<p><strong>Thoroughbred Diesel</strong> publishes its catalog publicly — there's no "
            "account to set up. Just tell us your markup percentage off retail and we'll compute "
            "your cost automatically.</p>"
            "<p>Enter a <strong>markup percentage</strong> (0-100) below and click "
            "<strong>Save</strong>. Catalog, pricing, and fitment data sync automatically after that.</p>"
            "<p><strong>Ordering</strong></p>"
            "<p>Thoroughbred Diesel has no ordering API, so orders go to your rep as a PDF "
            "purchase order by email. Enter the purchase-order email your Thoroughbred rep gave "
            "you below, plus an optional internal <strong>CC</strong> so your team gets a copy of "
            "every order, and click <strong>Save</strong>.</p>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.NTW,
        "name": "NTW",
        "description": (
            "Access NTW (TBC Corporation) tire cost and availability from your dealer feed, "
            "refreshed four times a day."
        ),
        "icon_url": PROVIDER_IMAGE_URLS["NTW"],
        "category": "Distributors",
        "connection_required_fields": [
            NTW_CREDENTIALS_SFTP_USER,
            NTW_CREDENTIALS_SFTP_PASSWORD,
        ],
        "order_connection_required_fields": [
            NTW_ORDER_CREDENTIALS_CLIENT_ID,
            NTW_ORDER_CREDENTIALS_CLIENT_SECRET,
            NTW_ORDER_CREDENTIALS_CUSTOMER_ID,
        ],
        "integration_time": "Data available within 1-2 hours",
        "installation_instructions_html": (
            "<p><strong>NTW</strong> connects with a product feed delivered through TBC "
            "Corporation&rsquo;s <strong>MOVEit</strong>, plus an API key and secret from "
            "TBC&rsquo;s developer portal for live stock checks and ordering. One email to NTW "
            "gets you access to both.</p>"

            "<p><strong>1. Email NTW</strong></p>"
            "<p>Send the message below to <strong>Tommy Williams</strong> at "
            "<a href=\"mailto:twilliams1@ntw.com\">twilliams1@ntw.com</a>, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> "
            "on CC:</p>"
            + _CALLOUT_OPEN +
            "<p>Hi Tommy,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering "
            "platform, and need two things set up for our NTW account [your account number]:</p>"
            "<ol>"
            "<li><strong>Product feed.</strong> Please set up our product, pricing and inventory "
            "feed through TBC&rsquo;s MOVEit and send us the login details.</li>"
            "<li><strong>API access.</strong> Please send us a login for TBC&rsquo;s developer "
            "portal so we can connect the Inventory and Order APIs.</li>"
            "</ol>"
            "<p>Could you also confirm our 10-digit NTW customer number?</p>"
            "<p>I&rsquo;ve copied AfterMarketScout support "
            "(support@aftermarketscout.com) in case you have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Connect the product feed</strong></p>"
            "<p>When TBC sends your MOVEit login, sign in once at "
            "<a href=\"https://moveit.tbccorp.com\" target=\"_blank\" rel=\"noopener\">moveit.tbccorp.com</a> "
            "and accept their security notice &mdash; TBC asks every new account to do this, and "
            "automated collection cannot do it for you.</p>"
            "<p>Then paste the <strong>username</strong> and <strong>password</strong> into the "
            "<strong>Product feed</strong> fields below and click "
            "<strong>Save feed credentials</strong>. The card will show "
            "<strong>Feed Connected</strong>, and your tires appear after the next file is "
            "collected. Paste rather than retype &mdash; a stray space is the most common reason "
            "a connection fails.</p>"

            "<p><strong>3. Create an application in TBC&rsquo;s developer portal</strong></p>"
            "<p>Sign in to the "
            "<a href=\"https://developerqa.tbccorp.com/tbccorp/qa/\" target=\"_blank\" rel=\"noopener\">"
            "TBC developer portal</a> with the login NTW sent you.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/ntw-step3a-tbc-portal-home.png\" "
            "alt=\"TBC developer portal home, listing InventoryService and OrderService\" "
            "style=\"max-width:100%;height:auto;\" /></p>"
            "<p>Go to <strong>Apps</strong> and create a new application:</p>"
            "<ul>"
            "<li><strong>Title:</strong> AfterMarketScout</li>"
            "<li><strong>Description:</strong> AfterMarketScout</li>"
            "<li><strong>Application OAuth Redirect URL(s):</strong> "
            "<code>https://api.aftermarketscout.com/api/integrations/ntw/oauth/callback/</code></li>"
            "</ul>"
            "<p>Click <strong>Save</strong>.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/ntw-step3b-create-application-filled.png\" "
            "alt=\"Create a new application form, filled in\" "
            "style=\"max-width:100%;height:auto;\" /></p>"

            "<p><strong>4. Add your API key and secret</strong></p>"
            "<p>TBC now shows your <strong>Key</strong> and <strong>Secret</strong>. The secret "
            "is shown <strong>only once</strong>, so copy both before clicking OK.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/ntw-step4-key-and-secret.png\" "
            "alt=\"New application credentials, showing Key and Secret\" "
            "style=\"max-width:100%;height:auto;\" /></p>"
            "<p>In AfterMarketScout, click <strong>+ Add account</strong> under "
            "<strong>Ordering</strong>, enter a label (for example &ldquo;Primary&rdquo;), paste "
            "the <strong>Key</strong> and <strong>Secret</strong>, add your "
            "<strong>NTW account number</strong> (the 10-digit number from step 1), and click "
            "<strong>Add Account</strong>. These three power <em>both</em> live stock checks and "
            "ordering, even though they are entered under Ordering &mdash; the product feed "
            "itself does not need them.</p>"

            "<p><strong>5. Subscribe your application to Inventory and Orders</strong></p>"
            "<p>Back in the portal, open <strong>InventoryService</strong>, click "
            "<strong>Select</strong> on the Default Plan and choose your AfterMarketScout "
            "application. Then do the same on <strong>OrderService</strong>. Both are required: "
            "stock checks use the first and ordering the second.</p>"
            "<p><img src=\"https://api.aftermarketscout.com/uploads/ntw-step5-default-plan-select.png\" "
            "alt=\"Default Plan with the Select button\" "
            "style=\"max-width:100%;height:auto;\" /></p>"
            "<p>The card will show <strong>Ordering Connected</strong>.</p>"

            "<p><strong>What you get</strong></p>"
            "<ul>"
            "<li>Your own NTW cost per tire and the quantity on hand at the warehouse that "
            "serves you, refreshed four times a day from the feed.</li>"
            "<li>Only tires NTW currently has in stock for you are listed. A tire that sells out "
            "drops out of the file, and we set it to zero rather than leaving a stale "
            "quantity behind.</li>"
            "<li>A live stock check on any tire&rsquo;s page, and ordering with NTW&rsquo;s own "
            "carrier options.</li>"
            "</ul>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>Closed the window before copying the secret?</strong> Delete the "
            "application under Apps and create a new one, then repeat steps 3 to 5.</li>"
            "<li><strong>Stock checks or orders do not work?</strong> Check that your application "
            "is subscribed to <em>both</em> InventoryService and OrderService (step 5). An "
            "unsubscribed application fails with &ldquo;Not registered to plan&rdquo;, which "
            "looks like a credential problem but is not.</li>"
            "<li><strong>Stock checks say the customer number is invalid?</strong> It is the "
            "10-digit number NTW confirmed in step 1, not your MOVEit username. It belongs with "
            "the API key and secret under Ordering, not with the feed login.</li>"
            "<li><strong>Feed connection fails?</strong> Re-paste the MOVEit login, and check the "
            "security notice in step 2 has been accepted. If it still fails, ask Tommy to confirm "
            "with TBC that the MOVEit account is active and has SFTP enabled.</li>"
            "<li><strong>Password stopped working?</strong> MOVEit accounts cannot change their "
            "own password, so a reset has to come from TBC.</li>"
            "<li><strong>More than one NTW account?</strong> Each account needs its own portal "
            "login and its own application. Repeat these steps for each.</li>"
            "</ul>"
        ),
    },
    {
        "kind": enums.BrandProviderKind.RANDYS_WORLDWIDE,
        "name": "RANDYS Worldwide",
        "description": (
            "RANDYS Worldwide's catalog, images and vehicle fitment are already loaded. Connecting "
            "adds your own dealer pricing and stock, which RANDYS deliver to a private SFTP folder "
            "we create for your company."
        ),
        "icon_url": "https://api.aftermarketscout.com/uploads/randys_logo.png",
        "category": "Distributors",
        "connection_required_fields": [],
        # Optional, not required: cost comes from RANDYS' own pricing file once they deliver one,
        # and this is only the stand-in until then. XDP requires its markup because that is its
        # only cost basis; here a company that would rather wait for real costs can leave it
        # blank and simply has no prices in the meantime.
        "connection_optional_fields": [RANDYS_CREDENTIALS_MARKUP],
        "relay_provisioned": True,
        "relay_credential_fields": ("sftp_user", "sftp_password"),
        "integration_time": "Catalog is available immediately; stock within 1 business day",
        # The connection details in the rep-email block are the company's own auto-provisioned
        # relay credentials, substituted per company by _render_relay_instructions_html. They are
        # placeholders here on purpose: a literal username/password baked into this file would
        # hand every company the same folder, and show one dealer another dealer's credentials.
        "installation_instructions_html": (
            "<p><strong>RANDYS Worldwide</strong>'s catalog of around 17,300 parts is already in "
            "AfterMarketScout, with descriptions, images and vehicle fitment for Yukon, Zumbrota, "
            "USA Standard Gear, ICON, Carli and their other brands. Connecting adds your own dealer "
            "pricing and stock, which RANDYS delivers to a private SFTP folder we&rsquo;ve created "
            "for your company. Orders go to your rep as a PDF purchase order by email. One email to "
            "your rep sets up both.</p>"

            "<p><strong>1. Email your RANDYS rep</strong></p>"
            "<p>Copy the message below and send it to your RANDYS rep, with "
            "<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> on CC. "
            "The connection details are unique to your company and already filled in. Keep them "
            "private, because anyone who has them can write to your feed folder.</p>"
            + _CALLOUT_OPEN +
            "<p>Hi,</p>"
            "<p>We use AfterMarketScout as our product information management (PIM) and ordering "
            "platform, and need two things set up for our RANDYS account:</p>"
            "<p><strong>1. SFTP feed delivery.</strong> Please deliver our dealer pricing and "
            "inventory files to AfterMarketScout&rsquo;s server:</p>"
            "<ul>"
            "<li>Host: <code>" + RANDYS_RELAY_SFTP_HOST + "</code></li>"
            "<li>Port: <code>" + str(RANDYS_RELAY_SFTP_PORT) + "</code></li>"
            "<li>Username: <code>{{SFTP_USER}}</code></li>"
            "<li>Password: <code>{{SFTP_PASSWORD}}</code></li>"
            "<li>Folder: <code>" + RANDYS_RELAY_SFTP_DIRECTORY + "</code></li>"
            "</ul>"
            "<p><strong>2. Purchase orders.</strong> Please confirm the email address we should send "
            "purchase orders to.</p>"
            "<p>I&rsquo;ve copied AfterMarketScout support "
            "(<a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a>) in "
            "case you have any technical questions.</p>"
            "<p>Thanks!</p>"
            "</div>"

            "<p><strong>2. Click Connect, and set a markup if you want prices straight away</strong></p>"
            "<p>AfterMarketScout starts watching your folder. The catalog is available right away. "
            "Your real cost and stock appear after RANDYS&rsquo; first delivery, which can take a few "
            "days depending on your rep.</p>"
            "<p>If you don&rsquo;t want to wait, enter a <strong>markup percentage</strong> (0-100) "
            "below. We&rsquo;ll work your cost back from RANDYS&rsquo; retail price "
            "(<code>cost = retail &times; (1 &minus; markup / 100)</code>) so you can sell in the "
            "meantime. The moment a real pricing file arrives it takes over automatically &mdash; you "
            "don&rsquo;t have to change anything, and we never present RANDYS&rsquo; retail price as "
            "though it were your cost.</p>"
            "<p>Leave it blank if you&rsquo;d rather wait for real dealer pricing. RANDYS parts will "
            "show in your catalog without a price until the file lands.</p>"

            "<p><strong>3. Set up ordering</strong></p>"
            "<p>Enter the purchase-order email your rep confirmed below. You can also add an internal "
            "CC so your team gets a copy of every order. Click <strong>Save</strong>.</p>"
            "<p>Orders go out as PDF emails, so confirmations and tracking come back from your rep "
            "directly rather than into AfterMarketScout.</p>"

            "<p><strong>Troubleshooting</strong></p>"
            "<ul>"
            "<li><strong>No files after a few days?</strong> Ask your rep to confirm the files went to "
            "the <code>" + RANDYS_RELAY_SFTP_DIRECTORY + "</code> folder using the username above. A "
            "file sent to another dealer&rsquo;s login won&rsquo;t show up here.</li>"
            "<li><strong>Stock or pricing looks out of date?</strong> We always use the newest file "
            "received. If updates have stopped, ask your rep to confirm RANDYS is still sending "
            "them.</li>"
            "<li><strong>No prices on RANDYS parts?</strong> Your pricing file hasn&rsquo;t arrived "
            "yet and no markup is set. Either ask your rep to include dealer pricing in the "
            "delivery, or set a markup percentage above to price them in the meantime.</li>"
            "<li><strong>Prices look like a markup, not your real cost?</strong> That is the "
            "fallback doing its job while you wait. Once RANDYS deliver a pricing file your actual "
            "cost replaces it automatically.</li>"
            "<li><strong>More than one RANDYS account?</strong> Each account needs its own folder. "
            "Email <a href=\"mailto:support@aftermarketscout.com\">support@aftermarketscout.com</a> "
            "and we&rsquo;ll create another one.</li>"
            "</ul>"
        ),
        # Email-channel ordering -- RANDYS have no order API of their own; see the matching note
        # on Turn 14 above.
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
    },
    # TEMPORARY: Holley Performance has no integration yet. This entry only collects the dealer's
    # B2B portal login (username + password) so we can see who has an account. To revert, delete this
    # entry and restore Holley to COMING_SOON_PROVIDERS below.
    {
        "kind": enums.BrandProviderKind.HOLLEY_PERFORMANCE,
        "name": "Holley Performance",
        "description": "Connect your Holley Performance B2B account.",
        "icon_url": "https://api.aftermarketscout.com/uploads/holley_logo.png",
        "category": "Distributors",
        "connection_required_fields": ["username", "password"],
        "integration_time": "We'll set up your connection and confirm by email",
        "installation_instructions_html": (
            "<p><strong>Holley Performance</strong> pricing and inventory are tied to your dealer account on "
            "the Holley B2B portal.</p>"
            "<ol>"
            "<li>Enter the <strong>username</strong> and <strong>password</strong> you use to sign in to the "
            "Holley B2B portal at <a href=\"https://b2b.holley.com\">b2b.holley.com</a>.</li>"
            "<li>Save the connection.</li>"
            "</ol>"
        ),
    },
    # Direct brand: Demon (powersports, product lines Demon and Rugged) sells direct to shops it approves.
    # Never self-connected (see the direct_brand refusals in the integrations service and views); never listed.
    {
        "kind": enums.BrandProviderKind.DEMON,
        "name": "Demon Powersports",
        "description": "Demon and Rugged powersports parts, sold direct to approved shops.",
        "icon_url": "https://api.aftermarketscout.com/uploads/demon_logo.png",
        "category": "Direct Brands",
        "direct_brand": True,
        "hidden": True,
        "product_lines": {"DEMON": "Demon", "RUGGED": "Rugged"},
        # File-name patterns for the files in the house relay folder (price list, fitment, daily stock: Demon names it
        # e.g. "2026-12-08-inventory.xlsx").
        "price_list_file_pattern": "Website Upload File*.xlsx",
        "fitment_file_patterns": {"DEMON": "Demon MC*.xlsx", "RUGGED": "Rugged MC*.xlsx"},
        "stock_file_pattern": "*inventory*",
        "connection_required_fields": [],
        "email_order_connection_required_fields": ["rep_email"],
        "email_order_connection_optional_fields": ["account_number", "cc_email", "reply_to_email"],
    },
]


def catalog_entry_for_kind(provider_kind: int) -> typing.Optional[typing.Dict[str, typing.Any]]:
    """
    The PROVIDER_CATALOG entry for a BrandProviderKind value, or None.

    Exists so code outside the API layer can ask the catalog what a provider actually supports
    -- the catalog is already the single source of truth for which credential forms a provider
    shows, and anything deciding which ORDER CHANNELS it offers has to agree with that or the UI
    and the dispatcher will disagree. See orders.registry.supports_email_ordering.
    """
    for entry in PROVIDER_CATALOG:
        kind = entry.get("kind")
        value = getattr(kind, "value", kind)
        if value == provider_kind:
            return entry
    return None


def direct_brand_kind_values() -> typing.List[int]:
    """BrandProviderKind values of the direct-brand catalog entries (their discontinued rows are never offered)."""
    return [getattr(entry["kind"], "value", entry["kind"]) for entry in PROVIDER_CATALOG if entry.get("direct_brand")]


def visible_provider_catalog() -> typing.List[typing.Dict[str, typing.Any]]:
    """
    PROVIDER_CATALOG minus entries flagged ``hidden`` — for the two places that list providers a
    company can *start* connecting (integrations catalog, onboarding picker). Everything else
    (validation, sync, provider detail) keeps reading PROVIDER_CATALOG directly, so hiding a
    provider never orphans a company already connected to it.
    """
    return [entry for entry in PROVIDER_CATALOG if not entry.get("hidden")]


_UPLOADS = "https://api.aftermarketscout.com/uploads"

# Holley Performance was the only entry here; it is temporarily a connectable PROVIDER_CATALOG entry
# (email + password) -- see the note on that entry. Restore it here when reverting.
COMING_SOON_PROVIDERS = []

"""
Shop-management provider catalog: list of connectable shop-management systems for the
shop-management integrations catalog. Used by seed_shop_management_providers and the shop
management catalog endpoint. Separate from PROVIDER_CATALOG (distributors) on purpose — see
ShopManagementProviders/CompanyShopManagementProviders in src/models.py.
"""
SHOP_MANAGEMENT_PROVIDER_CATALOG = [
    {
        "kind": enums.ShopManagementProviderKind.SHOPMONKEY,
        "name": "ShopMonkey",
        "description": "Connect your ShopMonkey shop management account.",
        "icon_url": f"{_UPLOADS}/shopmonkey_logo.png",
        "category": "Shop Management",
        "connection_required_fields": ["api_key"],
        # The credential fields that identify the external account: one account serves exactly one space.
        # Changing this needs a data migration that recomputes the stored credentials_fingerprint values (see 0257).
        "account_identity_fields": ["api_key"],
        "installation_instructions_html": (
            "<p><strong>ShopMonkey</strong> connections use an API key issued from your ShopMonkey account.</p>"
            "<ol>"
            '<li>Go to <a href="https://app.shopmonkey.cloud/settings/api" target="_blank" '
            'rel="noopener noreferrer">app.shopmonkey.cloud/settings/api</a>.</li>'
            "<li>Press <strong>New API key</strong>.</li>"
            "<li>Copy the key and paste it into the field below.</li>"
            "</ol>"
        ),
    },
]

# Field priority configuration for merging CATALOG and DISTRIBUTOR parts
# Each field maps to its primary source (CATALOG or DISTRIBUTOR)
# If field is null/empty in primary source, fallback to the other source
# Fields not listed default to CATALOG priority

BIGCOMMERCE_PART_FIELD_PRIORITY = {
    'brand_id': 'CATALOG',
    'product_title': 'CATALOG',
    'sku': 'DISTRIBUTOR',
    'mpn': 'CATALOG',
    'description': 'CATALOG',
    'images': 'DISTRIBUTOR',
    'custom_fields': 'CATALOG',
    'active': 'CATALOG',
    'default_price': 'DISTRIBUTOR',
    'cost': 'DISTRIBUTOR',
    'msrp': 'DISTRIBUTOR',
    'weight': 'DISTRIBUTOR',
    'width': 'DISTRIBUTOR',
    'height': 'DISTRIBUTOR',
    'depth': 'DISTRIBUTOR',
    'inventory': 'DISTRIBUTOR',
    'category': 'CATALOG',
    'subcategory': 'CATALOG',
}

# Mapping from Turn14 (category, subcategory) to PCDB (category, subcategory)
# Maps Turn14 category/subcategory pairs to their PCDB equivalents
TURN14_TO_PCDB_CATEGORY_MAP = {
    ("Deflectors", "Window Vents"): ("Exterior Accessories", "Window Deflectors"),
    ("Body Armor & Protection", "Skid Plates"): ("Exterior Protection", "Skid Plates"),
    ("Engine Components", "Gasket Kits"): ("Engine", "Gasket Sets"),
    ("Drivetrain", "Clutch Rebuild Kits"): ("Drivetrain", "Clutch Kits"),
    ("Suspension", "Suspension Controllers"): ("Suspension", "Suspension Electronics"),
    ("Engine Components", "Piston Sets - Powersports"): ("Engine Internal", "Pistons"),
    ("Suspension", "Fork Springs"): ("Suspension", "Springs"),
    ("Suspension", "Control Arms"): ("Suspension", "Control Arms"),
    ("Marketing", "POP Displays"): ("Merchandising", "Point of Purchase Displays"),
    ("Windshields", "Window Shades"): ("Exterior Accessories", "Window Shades"),
    ("Engine Components", "Valves"): ("Engine Internal", "Valves"),
    ("Drivetrain", "Clutch Covers"): ("Drivetrain", "Clutch Components"),
    ("Engine Components", "Bearings"): ("Engine Internal", "Bearings"),
    ("Engine Components", "Engines"): ("Engine", "Complete Engines"),
    ("Suspension", "Steering Stabilizer"): ("Steering", "Steering Stabilizers"),
    ("Engine Components", "Piston Sets - Forged - 5cyl"): ("Engine Internal", "Pistons"),
    ("Apparel", "Shirts"): ("Apparel", "Shirts"),
    ("Engine Components", "Head Gaskets"): ("Engine", "Head Gaskets"),
    ("Lights", "Work Lights"): ("Lighting", "Work Lights"),
    ("Roofs & Roof Accessories", "Chase Racks"): ("Exterior Accessories", "Chase Racks"),
    ("Engine Components", "Hardware - Singles"): ("Engine", "Hardware"),
    ("Suspension", "Alignment Kits"): ("Suspension", "Alignment Components"),
    ("Suspension", "Coilovers"): ("Suspension", "Coilover Kits"),
    ("Suspension", "Bump Stops"): ("Suspension", "Bump Stops"),
    ("Deflectors", "Hood Deflectors"): ("Exterior Accessories", "Hood Deflectors"),
    ("Lights", "Fog Lights"): ("Lighting", "Fog Lights"),
    ("Engine Components", "Piston Coating"): ("Engine Internal", "Piston Accessories"),
    ("Winches & Hitches", "Winch Accessories"): ("Winches", "Winch Accessories"),
    ("Suspension", "Tie Rods"): ("Steering", "Tie Rods"),
    ("Drivetrain", "Clutch Kits - Single"): ("Drivetrain", "Clutch Kits"),
    ("Suspension", "Coilover Components"): ("Suspension", "Coilover Components"),
    ("Engine Components", "Piston Rings"): ("Engine Internal", "Piston Rings"),
    ("Engine Components", "Piston Sets - Custom"): ("Engine Internal", "Pistons"),
    ("Nerf Bars & Running Boards", "Running Boards"): ("Exterior Accessories", "Running Boards"),
    ("Drivetrain", "Pressure Plates"): ("Drivetrain", "Clutch Pressure Plates"),
    ("Bumpers, Grilles & Guards", "Bumper Beams"): ("Body", "Bumper Reinforcements"),
    ("Brakes, Rotors & Pads", "Brake Line Kits"): ("Brakes", "Brake Lines"),
    ("Wheel and Tire Accessories", "Spare Tire Carriers"): ("Exterior Accessories", "Spare Tire Carriers"),
    ("Suspension", "Subframes"): ("Suspension", "Subframes"),
    ("Suspension", "Chassis Bracing"): ("Suspension", "Chassis Bracing"),
    ("Suspension", "Air Compressors"): ("Suspension", "Air Compressors"),
    ("Body Armor & Protection", "Body Armor & Rock Rails"): ("Exterior Protection", "Rock Sliders"),
    ("Drivetrain", "Axles"): ("Drivetrain", "Axle Shafts"),
    ("Lights", "Headlights"): ("Lighting", "Headlights"),
    ("Suspension", "Lift Springs"): ("Suspension", "Lift Springs"),
    ("Lights", "Sidemarkers & Indicators"): ("Lighting", "Side Marker Lights"),
    ("Drivetrain", "Diff Covers"): ("Drivetrain", "Differential Covers"),
    ("Suspension", "Lift Kits"): ("Suspension", "Lift Kits"),
    ("Fuel Delivery", "Fuel Tanks"): ("Fuel System", "Fuel Tanks"),
    ("Engine Components", "Pistons - Custom - Single"): ("Engine Internal", "Pistons"),
    ("Winches & Hitches", "Hitch Receivers"): ("Towing", "Hitch Receivers"),
    ("Lights", "Tail Lights"): ("Lighting", "Tail Lights"),
    ("Suspension", "Coilover Springs"): ("Suspension", "Springs"),
    ("Suspension", "Steering Knuckles & Spindles"): ("Steering", "Steering Knuckles"),
    ("Suspension", "Steering Dampers"): ("Steering", "Steering Dampers"),
    ("Floor Mats", "Floor Mats - Rubber"): ("Interior Accessories", "Floor Mats"),
    ("Truck Bed Accessories", "Cargo Organization"): ("Truck Bed", "Cargo Management"),
    ("Fuel Delivery", "Fuel Systems"): ("Fuel System", "Fuel System Kits"),
    ("Drivetrain", "Clutch Baskets"): ("Drivetrain", "Clutch Components"),
    ("Nerf Bars & Running Boards", "Side Steps"): ("Exterior Accessories", "Side Steps"),
    ("Suspension", "OE Replacement Springs"): ("Suspension", "Replacement Springs"),
    ("Suspension", "Sway Bar Endlinks"): ("Suspension", "Sway BCar End Links"),
    ("Exterior Styling", "Stickers/Decals/Banners"): ("Exterior Accessories", "Decals & Graphics"),
    ("Drivetrain", "Spindles"): ("Drivetrain", "Spindles"),
    ("Roofs & Roof Accessories", "Roofs"): ("Exterior Accessories", "Roof Panels"),
    ("Exterior Styling", "Exterior Trim"): ("Body", "Exterior Trim"),
    ("Engine Components", "Wiring Harnesses"): ("Electrical", "Wiring Harnesses"),
    ("Suspension", "Air Tank Components"): ("Suspension", "Air Suspension Components"),
    ("Drivetrain", "Transmission Mounts"): ("Drivetrain", "Transmission Mounts"),
    ("Suspension", "Shock Mounts & Camber Plates"): ("Suspension", "Shock Mounts"),
    ("Winches & Hitches", "Recovery Boards"): ("Recovery", "Traction Boards"),
    ("Engine Components", "Piston Sets - Forged - 6cyl"): ("Engine Internal", "Pistons"),
    ("Suspension", "Air Springs"): ("Suspension", "Air Springs"),
    ("Suspension", "Shock & Spring Kits"): ("Suspension", "Shock and Spring Kits"),
    ("Engine Components", "Piston Pins"): ("Engine Internal", "Piston Pins"),
    ("Exterior Styling", "Fenders"): ("Body", "Fenders"),
    ("Suspension", "Sway Bars"): ("Suspension", "Sway Bars"),
    ("Bumpers, Grilles & Guards", "Grilles"): ("Body", "Grilles"),
    ("Exterior Styling", "Antennas"): ("Exterior Accessories", "Antennas"),
    ("Exterior Styling", "Doors"): ("Body", "Doors"),
    ("Engine Components", "Valve Covers"): ("Engine", "Valve Covers"),
    ("Wheel and Tire Accessories", "Wheel Spacers & Adapters"): ("Wheels", "Wheel Spacers"),
    ("Roofs & Roof Accessories", "Roof Rack"): ("Exterior Accessories", "Roof Racks"),
    ("Drivetrain", "Clutch Discs"): ("Drivetrain", "Clutch Discs"),
    ("Winches & Hitches", "Winch Kit"): ("Winches", "Winches"),
    ("Interior Accessories", "Shift Knobs"): ("Interior Accessories", "Shift Knobs"),
    ("Suspension", "Traction Bars"): ("Suspension", "Traction Bars"),
    ("Nerf Bars & Running Boards", "Bed Steps"): ("Truck Bed", "Bed Steps"),
    ("Apparel", "Headwear"): ("Apparel", "Headwear"),
    ("Lights", "Light Covers and Guards"): ("Lighting", "Light Covers"),
    ("Suspension", "Lowering Kits"): ("Suspension", "Lowering Kits"),
    ("Truck Bed Accessories", "Bed Racks"): ("Truck Bed", "Bed Racks"),
    ("Wheel and Tire Accessories", "Lug Nuts"): ("Wheels", "Lug Nuts"),
    ("Safety", "Fire Safety"): ("Safety", "Fire Safety"),
    ("Suspension", "Lowering Springs"): ("Suspension", "Lowering Springs"),
    ("Suspension", "Air Tanks"): ("Suspension", "Air Suspension Tanks"),
    ("Roofs & Roof Accessories", "Cargo Boxes & Bags"): ("Exterior Accessories", "Cargo Boxes"),
    ("Exterior Styling", "Hoods"): ("Body", "Hoods"),
    ("Suspension", "Shackle Kits"): ("Suspension", "Leaf Spring Shackles"),
    ("Engine Components", "Piston Pin Locks"): ("Engine Internal", "Piston Pin Locks"),
    ("Apparel", "Keychains"): ("Merchandise", "Keychains"),
    ("Exterior Styling", "License Plate Relocation"): ("Exterior Accessories", "License Plate Brackets"),
    ("Engine Components", "Timing Chains"): ("Engine", "Timing Chains"),
    ("Engine Components", "Hardware Kits - Other"): ("Engine", "Hardware Kits"),
    ("Suspension", "Shocks and Struts"): ("Suspension", "Shocks and Struts"),
    ("Suspension", "Leveling Kits"): ("Suspension", "Leveling Kits"),
    ("Interior Accessories", "Dash & Interior Trim"): ("Interior Accessories", "Interior Trim"),
    ("Suspension", "Leaf Springs & Accessories"): ("Suspension", "Leaf Springs"),
    ("Data Acquisition", "Data Acquisition"): ("Electronics", "Data Acquisition"),
    ("Suspension", "Sway Bar Brackets"): ("Suspension", "Sway Bar Components"),
    ("Truck Bed Accessories", "Bed Bars"): ("Truck Bed", "Bed Bars"),
    ("Interior Accessories", "Relays"): ("Electrical", "Relays"),
    ("Suspension", "Spring Insulators"): ("Suspension", "Spring Insulators"),
    ("Lights", "Bulbs"): ("Lighting", "Light Bulbs"),
    ("Brakes, Rotors & Pads", "Brake Adapters"): ("Brakes", "Brake Adapters"),
    ("Forced Induction", "Intercoolers"): ("Forced Induction", "Intercoolers"),
    ("Fabrication", "Fuel Lines"): ("Fuel System", "Fuel Lines"),
    ("Interior Accessories", "Pedal Covers"): ("Interior Accessories", "Pedal Covers"),
    ("Programmers & Chips", "Switch Panels"): ("Electronics", "Switch Panels"),
    ("Drivetrain", "Driveshafts"): ("Drivetrain", "Driveshafts"),
    ("Suspension", "Ball Joints"): ("Suspension", "Ball Joints"),
    ("Gauges & Pods", "Gauges"): ("Interior Accessories", "Gauges"),
    ("Suspension", "Suspension Arms & Components"): ("Suspension", "Suspension Arms"),
    ("Interior Accessories", "Dash Mounts"): ("Interior Accessories", "Dash Mounts"),
    ("Lights", "Light Accessories and Wiring"): ("Lighting", "Lighting Accessories"),
    ("Engine Components", "Crankshafts"): ("Engine Internal", "Crankshafts"),
    ("Body Armor & Protection", "Mud Flaps"): ("Exterior Accessories", "Mud Flaps"),
    ("Bumpers, Grilles & Guards", "Bumpers - Steel"): ("Body", "Bumpers"),
    ("Fabrication", "Filler Necks"): ("Fuel System", "Filler Necks"),
    ("Exhaust, Mufflers & Tips", "Exhaust Valve Controllers"): ("Exhaust", "Exhaust Electronics"),
    ("Suspension", "Panhard Bars"): ("Suspension", "Panhard Bars"),
    ("Suspension", "Suspension Packages"): ("Suspension", "Suspension Kits"),
    ("Fabrication", "Brackets"): ("Fabrication", "Mounting Brackets"),
    ("Suspension", "Boots"): ("Suspension", "Protective Boots"),
    ("Lights", "Light Bars & Cubes"): ("Lighting", "Light Bars"),
    ("Engine Components", "Piston Sets - Forged - 8cyl"): ("Engine Internal", "Pistons"),
    ("Suspension", "Camber Kits"): ("Suspension", "Camber Kits"),
    ("Truck Bed Accessories", "Truck Bed Rail Protectors"): ("Truck Bed", "Bed Rail Protectors"),
    ("Fabrication", "Clamps"): ("Fabrication", "Clamps"),
    ("Exhaust, Mufflers & Tips", "Exhaust Hardware"): ("Exhaust", "Exhaust Hardware"),
    ("Suspension", "Steering Racks"): ("Steering", "Steering Racks"),
    ("Engine Components", "Wiring Connectors"): ("Electrical", "Electrical Connectors"),
    ("Drivetrain", "Diff Braces"): ("Drivetrain", "Differential Braces"),
    ("Suspension", "Air Suspension Kits"): ("Suspension", "Air Suspension Kits"),
    ("Engine Components", "Piston Sets - Forged - 4cyl"): ("Engine Internal", "Pistons"),
    ("Exterior Styling", "Hood Pins"): ("Exterior Accessories", "Hood Pins"),
    ("Suspension", "Bushing Kits"): ("Suspension", "Bushing Kits"),
    ("Bumpers, Grilles & Guards", "Bumper Accessories"): ("Body", "Bumper Accessories"),
    ("Suspension", "Air Compressor Systems"): ("Suspension", "Air Compressor Systems"),
    ("Engine Components", "Engine Hardware"): ("Engine", "Engine Hardware"),
    ("Body Armor & Protection", "Wheel Well Liners"): ("Exterior Protection", "Wheel Well Liners"),
    ("Truck Bed Accessories", "Bed Liners"): ("Truck Bed", "Bed Liners"),
    ("Oils & Oil Filters", "Hydraulic Oils"): ("Fluids", "Hydraulic Fluid"),
    ("Uncategorized", "Uncategorized"): ("Miscellaneous", "Uncategorized"),
    ("Lights", "Light Mounts"): ("Lighting", "Light Mounts"),
    ("Suspension", "Suspension Arm Bushings"): ("Suspension", "Control Arm Bushings"),
    ("Engine Components", "Pistons - Forged - Single"): ("Engine Internal", "Pistons"),
    ("Fuel Delivery", "Fuel Caps"): ("Fuel System", "Fuel Caps"),
    ("Fender Flares & Trim", "Fender Flares"): ("Exterior Accessories", "Fender Flares"),
    ("Truck Bed Accessories", "Tailgate Accessories"): ("Truck Bed", "Tailgate Accessories"),
    ("Tools", "Tools"): ("Tools", "Automotive Tools"),
    ("Exterior Styling", "Tool Storage"): ("Exterior Accessories", "Tool Storage"),
    ("Truck Bed Accessories", "Truck Bed Cover Replacement Parts"): ("Truck Bed", "Tonneau Covers"),
    ("Truck Bed Accessories", "Cargo Tie-Downs"): ("Truck Bed", "Cargo Tie-Downs"),
    ("Exhaust, Mufflers & Tips", "Catback"): ("Exhaust", "Cat-Back Systems"),
    ("Lights", "Interior Lighting"): ("Lighting", "Interior Lighting"),
    ("Tonneau Covers", "Bed Covers - Folding"): ("Truck Bed", "Tonneau Covers"),
    ("Programmers & Chips", "Programmer Accessories"): ("Electronics", "Programmer Accessories"),
    ("Fabrication", "Hoses"): ("Fabrication", "Hoses"),
    ("Tonneau Covers", "Bed Caps"): ("Truck Bed", "Tonneau Covers"),
    ("Suspension", "Fork Cartridge Kits"): ("Suspension", "Fork Components"),
    ("Exhaust, Mufflers & Tips", "Tips"): ("Exhaust", "Exhaust Tips"),
    ("Forced Induction", "Turbochargers"): ("Forced Induction", "Turbochargers"),
    ("Exhaust, Mufflers & Tips", "Connecting Pipes"): ("Exhaust", "Exhaust Pipes"),
    ("Bumpers, Grilles & Guards", "Grille Guards"): ("Body", "Grille Guards"),
    ("Tonneau Covers", "Tonneau Covers - Retractable"): ("Truck Bed", "Tonneau Covers"),
    ("Roofs & Roof Accessories", "Storage Racks"): ("Exterior Accessories", "Roof Racks"),
    ("Fabrication", "Fittings"): ("Fabrication", "Fittings"),
    ("Wheels", "Wheels - Cast"): ("Wheels", "Wheels"),
    ("Truck Bed Accessories", "Truck Boxes & Storage"): ("Truck Bed", "Storage Boxes"),
    ("Fabrication", "Heat Shields"): ("Fabrication", "Heat Shields"),
    ("Exterior Styling", "Spray Bottles"): ("Exterior Accessories", "Cleaning Supplies"),
    ("Exhaust, Mufflers & Tips", "Resonators"): ("Exhaust", "Resonators"),
    ("Air Intake Systems", "Air Intake Components"): ("Air Intake", "Air Intake Components"),
    ("Suspension", "Caster Kits"): ("Suspension", "Caster Kits"),
    ("Tonneau Covers", "Bed Covers - Hinged"): ("Truck Bed", "Tonneau Covers"),
    ("Fuel Delivery", "Fuel Pumps"): ("Fuel System", "Fuel Pumps"),
    ("Exhaust, Mufflers & Tips", "Muffler"): ("Exhaust", "Mufflers"),
    ("Engine Components", "Mass Air Flow Sensors"): ("Engine", "Mass Air Flow Sensors"),
    ("Exhaust, Mufflers & Tips", "X Pipes"): ("Exhaust", "X-Pipes"),
    ("Exhaust, Mufflers & Tips", "Headers & Manifolds"): ("Exhaust", "Headers"),
    ("Programmers & Chips", "Programmers & Tuners"): ("Electronics", "Programmers & Tuners"),
    ("Programmers & Chips", "In-Line Modules"): ("Electronics", "Performance Modules"),
    ("Tonneau Covers", "Bed Covers - Roll Up"): ("Truck Bed", "Tonneau Covers"),
    ("Marketing", "Marketing"): ("Merchandising", "Marketing Materials"),
    ("Lights", "Light Strip LED"): ("Lighting", "LED Light Strips"),
    ("Wheel and Tire Accessories", "Wheel Center Caps"): ("Wheels", "Center Caps"),
    ("Fabrication", "Steel Tubing"): ("Fabrication", "Steel Tubing"),
    ("Truck Bed Accessories", "Truck Bed Rack"): ("Truck Bed", "Bed Racks"),
    ("Air Intake Systems", "Scoops & Snorkels"): ("Air Intake", "Air Intake Scoops"),
    ("Tonneau Covers", "Tonneau Covers - Roll Up"): ("Truck Bed", "Tonneau Covers"),
    ("Tonneau Covers", "Tonneau Covers - Hard Fold"): ("Truck Bed", "Tonneau Covers"),
    ("Tonneau Covers", "Retractable Bed Covers"): ("Truck Bed", "Tonneau Covers"),
    ("Programmers & Chips", "Throttle Controllers"): ("Electronics", "Throttle Controllers"),
    ("Roofs & Roof Accessories", "Hard Top Accessories"): ("Exterior Accessories", "Hard Top Accessories"),
    ("Lights", "Lights Bed Rail"): ("Lighting", "Bed Rail Lights"),
    ("Suspension", "Strut Bars"): ("Suspension", "Strut Bars"),
    ("Forced Induction", "Reservoirs"): ("Forced Induction", "Reservoirs"),
    ("Exhaust, Mufflers & Tips", "Axle Back"): ("Exhaust", "Axle-Back Systems"),
}

