const COUNTRY_TO_ISO2 = {
  "Australia": "AU",
  "China": "CN",
  "Japan": "JP",
  "Bahrain": "BH",
  "Saudi Arabia": "SA",
  "United States": "US",
  "USA": "US",
  "Italy": "IT",
  "Monaco": "MC",
  "Spain": "ES",
  "Canada": "CA",
  "Austria": "AT",
  "United Kingdom": "GB",
  "UK": "GB",
  "Belgium": "BE",
  "Hungary": "HU",
  "Netherlands": "NL",
  "Azerbaijan": "AZ",
  "Singapore": "SG",
  "Mexico": "MX",
  "Brazil": "BR",
  "Qatar": "QA",
  "Abu Dhabi": "AE",
  "UAE": "AE",
  "United Arab Emirates": "AE",
};

function isoToFlagEmoji(iso2) {
  const normalized = String(iso2 || "").trim().toUpperCase();
  if (!/^[A-Z]{2}$/.test(normalized)) return "";
  const base = 127397;
  return String.fromCodePoint(...[...normalized].map((c) => base + c.charCodeAt(0)));
}

export function countryToFlagEmoji(country) {
  const code = COUNTRY_TO_ISO2[String(country || "").trim()] || "";
  return isoToFlagEmoji(code);
}

export function countryToIso2(country) {
  return COUNTRY_TO_ISO2[String(country || "").trim()] || "";
}
