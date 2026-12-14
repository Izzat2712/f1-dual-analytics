import React, { useState } from "react";
import { driverPhotoSlug, slugifyTeamName } from "../../shared/IdentityImages.jsx";
import { teammatePortrait } from "./teammateIdentity.js";

const cutouts = import.meta.glob("/src/assets/driver-cutouts/*/*/*.webp", {
  eager: true, query: "?url", import: "default",
});

export default function SeasonDriverImage({ driver, season, constructor, portraitOnly = false }) {
  const slug = driverPhotoSlug(driver);
  const cutout = !portraitOnly && cutouts[`/src/assets/driver-cutouts/${season}/${slugifyTeamName(constructor)}/${slug}.webp`];
  const portrait = teammatePortrait(slug, season, constructor);
  const candidates = [[cutout, "cutout"], [portrait, "portrait"]].filter(([url]) => url);
  const [index, setIndex] = useState(0);
  const [loaded, setLoaded] = useState(false);
  const asset = candidates[index];

  return (
    <div className="teammate-driver-image" aria-hidden="true">
      <div className="teammate-driver-placeholder" hidden={loaded} />
      {asset && (
        <img key={asset[0]} className={`teammate-${asset[1]}`} src={asset[0]} alt=""
          style={{ visibility: loaded ? "visible" : "hidden" }}
          onLoad={() => setLoaded(true)} onError={() => { setLoaded(false); setIndex(index + 1); }} />
      )}
    </div>
  );
}
