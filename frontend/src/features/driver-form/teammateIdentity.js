// The legacy portrait importer can copy another season's picture into a season folder.
// These are the known suit mismatches in the checked-in portraits.
const PORTRAIT_CONSTRUCTORS = {
  2022: { devries: [], hulkenberg: [] },
  2023: { lawson: [] },
  2024: { bearman: ["Haas F1 Team"] },
  2025: { colapinto: [], lawson: ["Red Bull"], tsunoda: ["Red Bull"] },
  2026: { lawson: ["RB F1 Team"], tsunoda: [] },
};

// Display metadata from Formula 1 entry and race results. Pairings come from the API.
const RACE_NUMBERS = {
  albon: 23, alonso: 14, antonelli: 12, bearman: 87, bortoleto: 5, bottas: 77,
  camara: 51, colapinto: 43, devries: 21, doohan: 7, gasly: 10, giovinazzi: 99,
  hadjar: 6, hamilton: 44, hirakawa: 50, hulkenberg: 27, kubica: 88, latifi: 6,
  lawson: 30, leclerc: 16, lindblad: 41, magnussen: 20, mazepin: 9, norris: 4,
  ocon: 31, perez: 11, piastri: 81, raikkonen: 7, ricciardo: 3, russell: 63,
  sainz: 55, sargeant: 2, schumacher: 47, stroll: 18, tsunoda: 22, verstappen: 1,
  vettel: 5, zhou: 24,
};

const SEASON_NUMBERS = {
  2021: { verstappen: 33 },
  2022: { devries: 45 },
  2023: { lawson: 40 },
  2024: { doohan: 61 },
  2026: { norris: 1, verstappen: 3 },
};

export function teammateRaceNumber(slug, season, constructor) {
  if (season < 2021 || season > 2026) return undefined;
  if (season === 2024 && slug === "bearman") {
    return { Ferrari: 38, "Haas F1 Team": 50 }[constructor];
  }
  return SEASON_NUMBERS[season]?.[slug] ?? RACE_NUMBERS[slug];
}

export function teammatePortrait(slug, season, constructor) {
  if (!slug) return undefined;
  const verifiedConstructors = PORTRAIT_CONSTRUCTORS[season]?.[slug];
  if (verifiedConstructors && !verifiedConstructors.includes(constructor)) return undefined;
  return `/assets/drivers/${season}/${slug}.png`;
}
