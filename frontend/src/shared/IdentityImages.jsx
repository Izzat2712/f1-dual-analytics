import React from "react";
import { normalizeName } from "./normalizeName.js";

const TEAM_SLUGS = {
  "McLaren": "mclaren",
  "Red Bull": "red-bull",
  "Ferrari": "ferrari",
  "Mercedes": "mercedes",
  "Aston Martin": "aston-martin",
  "Williams": "williams",
  "RB F1 Team": "rb-f1-team",
  "Haas F1 Team": "haas-f1-team",
  "Sauber": "sauber",
  "Alpine F1 Team": "alpine-f1-team",
  "Alfa Romeo": "alfa-romeo",
  "AlphaTauri": "alphatauri",
};

const DRIVER_PHOTO_SLUGS = {
  "alexander albon": "albon",
  "andrea kimi antonelli": "antonelli",
  "arvid lindblad": "lindblad",
  "antonio giovinazzi": "giovinazzi",
  "carlos sainz": "sainz",
  "charles leclerc": "leclerc",
  "daniel ricciardo": "ricciardo",
  "esteban ocon": "ocon",
  "fernando alonso": "alonso",
  "franco colapinto": "colapinto",
  "gabriel bortoleto": "bortoleto",
  "george russell": "russell",
  "guanyu zhou": "zhou",
  "isack hadjar": "hadjar",
  "jack doohan": "doohan",
  "kevin magnussen": "magnussen",
  "kimi antonelli": "antonelli",
  "kimi raikkonen": "raikkonen",
  "lance stroll": "stroll",
  "lando norris": "norris",
  "lewis hamilton": "hamilton",
  "liam lawson": "lawson",
  "logan sargeant": "sargeant",
  "max verstappen": "verstappen",
  "mick schumacher": "schumacher",
  "nicholas latifi": "latifi",
  "nico hulkenberg": "hulkenberg",
  "nikita mazepin": "mazepin",
  "nyck de vries": "devries",
  "oliver bearman": "bearman",
  "oscar piastri": "piastri",
  "pierre gasly": "gasly",
  "rafael camara": "camara",
  "robert kubica": "kubica",
  "ryo hirakawa": "hirakawa",
  "sebastian vettel": "vettel",
  "sergio perez": "perez",
  "valtteri bottas": "bottas",
  "yuki tsunoda": "tsunoda",
};

export function slugifyTeamName(teamName) {
  const direct = TEAM_SLUGS[teamName];
  if (direct) {
    return direct;
  }
  return String(teamName || "")
    .toLowerCase()
    .replace(/\s+/g, "-")
    .replace(/\./g, "")
    .replace(/'/g, "")
    .replace(/&/g, "and");
}

export function driverPhotoSlug(driverName) {
  return DRIVER_PHOTO_SLUGS[normalizeName(driverName)];
}

function getDriverPhotoCandidates(driverName, season, roundNo) {
  const slug = driverPhotoSlug(driverName);
  if (!slug) {
    return ["/assets/driver-placeholder.svg"];
  }
  return [
    `/assets/drivers/${season}/${roundNo}/${slug}.png`,
    `/assets/drivers/${season}/${slug}.png`,
    `/assets/drivers/${slug}.png`,
    "/assets/driver-placeholder.svg",
  ];
}

function getTeamLogoCandidates(teamName, season, roundNo) {
  const slug = slugifyTeamName(teamName);
  if (!slug) {
    return ["/assets/team-placeholder.svg"];
  }
  return [
    `/assets/teams/${season}/${roundNo}/${slug}.png`,
    `/assets/teams/${season}/${slug}.png`,
    `/assets/teams/${slug}.png`,
    "/assets/team-placeholder.svg",
  ];
}

export function DriverAvatar({ driverName, season, roundNo }) {
  const candidates = getDriverPhotoCandidates(driverName, season, roundNo);
  return (
    <img
      className="avatar-img"
      src={candidates[0]}
      data-candidates={JSON.stringify(candidates)}
      data-idx="0"
      alt={`${driverName} portrait`}
      onError={(e) => {
        const img = e.currentTarget;
        const all = JSON.parse(img.dataset.candidates || "[]");
        const idx = Number(img.dataset.idx || "0");
        const next = all[idx + 1];
        if (next) {
          img.src = next;
          img.dataset.idx = String(idx + 1);
          return;
        }
        img.style.display = "none";
      }}
    />
  );
}

export function TeamLogo({ teamName, season, roundNo }) {
  const candidates = getTeamLogoCandidates(teamName, season, roundNo);
  return (
    <img
      className="team-logo"
      src={candidates[0]}
      data-candidates={JSON.stringify(candidates)}
      data-idx="0"
      alt={`${teamName} logo`}
      onError={(e) => {
        const img = e.currentTarget;
        const all = JSON.parse(img.dataset.candidates || "[]");
        const idx = Number(img.dataset.idx || "0");
        const next = all[idx + 1];
        if (next) {
          img.src = next;
          img.dataset.idx = String(idx + 1);
          return;
        }
        img.style.display = "none";
      }}
    />
  );
}
