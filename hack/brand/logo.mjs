// Draws the Kaptain logo into docs/brand/logo.
//
// The mark is six isometric cubes forming a K: a blue bar, a gold arm, and a
// red cube at the top right. Each face color is a single merged path with
// hidden geometry removed. Each color also extends 1 unit under the colors
// painted after it, so anti-aliased shared edges never let the background show
// through as hairline seams.
//
// The colors read on light and dark backgrounds alike, so there is one logo.
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pc from 'polygon-clipping';
import { Resvg } from '@resvg/resvg-js';

const OUT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../docs/brand/logo');
// Front, lit top, and shaded side of each paint, in painting order.
const PAINT = {
  blue: { f: '#2F6FEB', t: '#6AA5FF', s: '#1F4FB8' },
  red: { f: '#F0473A', t: '#FF8A7A', s: '#B92E24' },
  gold: { f: '#F5B400', t: '#FFD866', s: '#C98F00' },
};
// Each cube's place on the 3x3 grid and its paint.
const K3 = [[0, 0, 'blue'], [0, 1, 'blue'], [0, 2, 'blue'], [1, 1, 'gold'], [2, 0, 'red'], [2, 2, 'gold']];
const C = 26, D = 11, EPS = 1.0;

// Top, side, and front faces of each cube in painter's order.
function faces() {
  const out = [];
  const cubes = [...K3].sort((a, b) => (b[1] - a[1]) || (a[0] - b[0]));
  for (const [cx, cy, k] of cubes) {
    const x = cx * C, y = cy * C, col = PAINT[k];
    out.push({ key: k + 't', fill: col.t, poly: [[x, y], [x + D, y - D], [x + C + D, y - D], [x + C, y]] });
    out.push({ key: k + 's', fill: col.s, poly: [[x + C, y], [x + C + D, y - D], [x + C + D, y + C - D], [x + C, y + C]] });
    out.push({ key: k + 'f', fill: col.f, poly: [[x, y], [x + C, y], [x + C, y + C], [x, y + C]] });
  }
  return out;
}

// Visible region of each face color.
function regions() {
  const all = faces();
  let covered = [];
  const vis = new Map();
  for (let i = all.length - 1; i >= 0; i--) {
    const f = all[i];
    const geom = [[[...f.poly, f.poly[0]]]];
    const v = covered.length ? pc.difference(geom, covered) : geom;
    covered = covered.length ? pc.union(covered, geom) : geom;
    if (!v.length) continue;
    const r = vis.get(f.key);
    vis.set(f.key, { fill: f.fill, geom: r ? pc.union(r.geom, v) : v });
  }
  return Object.keys(PAINT).flatMap(p => ['f', 's', 't'].map(k => p + k)).filter(k => vis.has(k)).map(k => vis.get(k));
}

const shift = (g, dx, dy) => g.map(p => p.map(r => r.map(([x, y]) => [x + dx, y + dy])));
function dilate(g, e) {
  const dirs = [[e, 0], [-e, 0], [0, e], [0, -e], [e, e], [e, -e], [-e, e], [-e, -e]];
  return pc.union(g, ...dirs.map(([dx, dy]) => shift(g, dx, dy)));
}

function layers() {
  const rs = regions();
  return rs.map((r, i) => {
    const later = rs.slice(i + 1).map(x => x.geom);
    if (!later.length) return r;
    const under = pc.intersection(dilate(r.geom, EPS), pc.union(...later));
    return { fill: r.fill, geom: under.length ? pc.union(r.geom, under) : r.geom };
  });
}

const num = v => (Math.round(v * 100) / 100).toString();
function pathData(g) {
  return g.flatMap(poly => poly.map(ring => {
    const pts = ring.slice(0, -1);
    return 'M' + pts.map(([x, y]) => `${num(x)} ${num(y)}`).join('L') + 'Z';
  })).join('');
}

function svg(vb, bg) {
  let body = layers().map(l => `<path d="${pathData(l.geom)}" fill="${l.fill}" fill-rule="evenodd"/>`).join('');
  if (bg) body = `<rect x="${bg.x}" y="${bg.y}" width="${bg.w}" height="${bg.w}" rx="${bg.rx}" fill="${bg.fill}"/>` + body;
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="${vb}">${body}</svg>\n`;
}

const LOGO_VB = '-2 -13 93 93';
const ICON = { x: -22.92, y: -33.92, w: 134.85, rx: 29.67, fill: '#0B1F3A' };
const files = {
  'kaptain-logo.svg': svg(LOGO_VB),
  'kaptain-icon.svg': svg(`${ICON.x} ${ICON.y} ${ICON.w} ${ICON.w}`, ICON),
};
fs.mkdirSync(OUT, { recursive: true });
for (const [f, s] of Object.entries(files)) fs.writeFileSync(path.join(OUT, f), s);
fs.writeFileSync(path.join(OUT, 'kaptain-icon-512.png'),
  new Resvg(files['kaptain-icon.svg'], { fitTo: { mode: 'width', value: 512 } }).render().asPng());
