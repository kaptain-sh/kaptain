"""Draws the Kaptain README banner as SVG frames.

Usage: banner.py OUTDIR

Writes OUTDIR/frames/0000.svg..0299.svg (1500x500, a 12-second loop at 25 fps)
and OUTDIR/title.svg, the logo and name that are drawn over every frame.

The logo sits in the center with the name below it. Three columns of tiles
flank it on each side. Each tile has its own color and holds one white icon for
what a node autoscaler deals in: CPU, GPU, pods, AI agents, storage, cost, and
scale. Tiles on the same side never show the same color at once, and the
columns next to the logo are never gold, so they do not blend into its arm.
A tile falls in at a slight angle, is caught mid-air, and knocks the tile below
it out of the frame. Tiles rest at different heights, so they spread above and
below the logo instead of lining up beside it.

Contact points come from the tilted tile outlines, so a knocked tile spins the
way it was hit, and the new tile rocks before it settles. All randomness is a
hash of the tile's place in its column, so the loop is seamless.

Gradients are kept off the tiles, because the GIF palette shows them as bands.
"""
import math
import os
import re
import sys

if len(sys.argv) != 2: sys.exit(__doc__)
OUT = sys.argv[1]
LOGO = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../docs/brand/logo/kaptain-logo.svg")

W, H = 1500, 500
FPS, N = 25, 300
BG, INK, GLYPH = "#F7F8FC", "#1F2328", "#FFFFFF"
TILE = dict(blue="#3B82F6", gold="#F5B400", green="#12B886", orange="#FF6B3D", purple="#8B5CF6", pink="#F0529C")
G = 1300.0                 # gravity, px/s^2
SPAWN = -110.0             # centre height where tiles start falling, far enough up that high-resting tiles fall in from off-frame

FAN_BLADE = "M0 0C2.70 -2.70 5.15 -1.23 4.80 0.98C2.94 1.86 1.23 1.08 0 0Z"

# Icons on a 24-unit grid, drawn with the tile's icon color {c}. Cut-outs are filled with the tile color {t}.
ICON = {
    "cpu": '<rect x="6" y="6" width="12" height="12" rx="2.5"/><rect x="9.6" y="9.6" width="4.8" height="4.8" rx="1" fill="{c}" stroke="none"/>'
           '<path d="M9.5 2.5v3.5M14.5 2.5v3.5M9.5 18v3.5M14.5 18v3.5M2.5 9.5h3.5M2.5 14.5h3.5M18 9.5h3.5M18 14.5h3.5"/>',
    # A graphics card: a solid board with a five-blade fan, gold fingers, and a bracket.
    "gpu": '<rect x="1.5" y="3.5" width="18.5" height="14" rx="2.2" fill="{c}" stroke="none"/>'
           '<circle cx="10.75" cy="10.6" r="5.4" fill="{t}" stroke="none"/>'
           + "".join(f'<path transform="translate(10.75 10.6) rotate({a})" d="{FAN_BLADE}" fill="{{c}}" stroke="none"/>'
                     for a in range(0, 360, 72))
           + '<circle cx="10.75" cy="10.6" r="1.2" fill="{t}" stroke="none"/>'
           '<rect x="4" y="16.5" width="12.5" height="4" rx=".8" fill="{c}" stroke="none"/>'
           '<rect x="9.6" y="18.1" width="1.3" height="2.6" fill="{t}" stroke="none"/><path d="M22.5 2.5v18.5"/>',
    # Three stacked cubes. Each has a lit top and two darker sides, split by thin seams.
    "pod": '<g fill="{c}" stroke="{t}" stroke-width=".7">'
           '<path d="M12 1.5 17.2 4.5 12 7.5 6.8 4.5z"/><path d="M6.8 4.5 12 7.5 12 13.5 6.8 10.5z" fill-opacity=".8"/>'
           '<path d="M12 7.5 17.2 4.5 17.2 10.5 12 13.5z" fill-opacity=".6"/>'
           '<path d="M6.8 10.5 12 13.5 6.8 16.5 1.61 13.5z"/><path d="M1.61 13.5 6.8 16.5 6.8 22.5 1.61 19.5z" fill-opacity=".8"/>'
           '<path d="M6.8 16.5 12 13.5 12 19.5 6.8 22.5z" fill-opacity=".6"/>'
           '<path d="M17.2 10.5 22.39 13.5 17.2 16.5 12 13.5z"/><path d="M12 13.5 17.2 16.5 17.2 22.5 12 19.5z" fill-opacity=".8"/>'
           '<path d="M17.2 16.5 22.39 13.5 22.39 19.5 17.2 22.5z" fill-opacity=".6"/></g>',
    # AI sparkles: one large and two small four-point stars.
    "spark": '<g fill="{c}" stroke="none"><path d="M10 4Q11.44 11.56 19 13Q11.44 14.44 10 22Q8.56 14.44 1 13Q8.56 11.56 10 4z"/>'
             '<path d="M19 1.4Q19.58 4.42 22.6 5Q19.58 5.58 19 8.6Q18.42 5.58 15.4 5Q18.42 4.42 19 1.4z"/>'
             '<path d="M19.5 17.3Q19.85 19.15 21.7 19.5Q19.85 19.85 19.5 21.7Q19.15 19.85 17.3 19.5Q19.15 19.15 19.5 17.3z"/></g>',
    "db": '<ellipse cx="12" cy="5.5" rx="8" ry="3"/><path d="M4 5.5v13c0 1.66 3.58 3 8 3s8-1.34 8-3v-13M4 12c0 1.66 3.58 3 8 3s8-1.34 8-3"/>',
    "coin": '<circle cx="12" cy="12" r="10"/><path d="M15.2 8.7c-.6-.9-1.7-1.5-3.2-1.5-1.9 0-3.2 1-3.2 2.3 0 3.1 6.4 1.6 6.4 4.9 '
            '0 1.4-1.4 2.4-3.2 2.4-1.6 0-2.8-.6-3.4-1.6M12 5.2v2M12 16.8v2"/>',
    "bolt": '<path d="M13.5 2 4.5 13.5h7L10.5 22l9-11.5h-7z" fill="{c}"/>',
    "gauge": '<path d="M3.5 17.5a9 9 0 1 1 17 0"/><path d="M12 14.5l4.5-4.5"/><circle cx="12" cy="14.5" r="1.9" fill="{c}" stroke="none"/>',
    "bars": '<g fill="{c}" stroke="none"><rect x="3" y="13" width="4.5" height="8" rx="1.2"/><rect x="9.75" y="8" width="4.5" height="13" rx="1.2"/>'
            '<rect x="16.5" y="3" width="4.5" height="18" rx="1.2"/></g>',
    "scale": '<path d="M14.5 3H21v6.5M9.5 21H3v-6.5M21 3l-7 7M3 21l7-7"/>',
    "cloud": '<g fill="{c}" stroke="none"><circle cx="7.5" cy="14" r="4.5"/><circle cx="12.8" cy="10" r="5.8"/><circle cx="17.5" cy="14.5" r="4"/>'
             '<rect x="7.5" y="13" width="10" height="5.5"/></g>',
    "cube": '<path d="M12 2.5 20.5 7.25v9.5L12 21.5l-8.5-4.75v-9.5zM3.5 7.25 12 12l8.5-4.75M12 12v9.5"/>',
    "globe": '<circle cx="12" cy="12" r="10"/><ellipse cx="12" cy="12" rx="4.2" ry="10"/><path d="M2 12h20"/>',
}

# x, hit frames within the loop, knock-out direction, (icon, tile color, tile size, rest line)
#
# Rest lines alternate high and low within a column. A tile can rest at most about 80 px above the tile it
# knocks out, or it would not drop after the hit. The columns are phased so that each side of the logo
# rarely has more than one tile at mid-height.
COLS = [
    (86, (10, 95, 190, 262), -1,
     [("cpu", "blue", 123, 395), ("coin", "gold", 108, 315), ("cube", "green", 132, 235), ("pod", "orange", 112, 155)]),
    (242, (48, 150, 240), -1,
     [("gpu", "green", 132, 255), ("bolt", "orange", 110, 175), ("db", "gold", 119, 95)]),
    (394, (28, 122, 205, 284), -1,
     [("scale", "pink", 108, 185), ("spark", "purple", 116, 95), ("cloud", "blue", 112, 335), ("gauge", "purple", 105, 270)]),
    (1104, (18, 110, 196), 1,
     [("globe", "green", 123, 235), ("bars", "pink", 112, 395), ("gpu", "orange", 108, 315)]),
    (1262, (40, 128, 176, 252), 1,
     [("cpu", "purple", 112, 315), ("cloud", "green", 132, 235), ("coin", "blue", 108, 165), ("spark", "gold", 121, 395)]),
    (1414, (64, 168, 270), 1,
     [("pod", "orange", 119, 95), ("gauge", "purple", 130, 255), ("cube", "pink", 108, 175)]),
]


def F(v): return f"{v:.1f}"
def clamp(x, a=-1.0, b=1.0): return a if x < a else b if x > b else x


def hashf(*k):
    """Deterministic noise in [0, 1)."""
    x = math.sin(sum((i + 1)*12.9898*v for i, v in enumerate(k)) + 0.5)*43758.5453
    return x - math.floor(x)


class Tile:
    def __init__(s, ci, j):
        x, _, s.out, seq = COLS[ci]
        icon, color, S, rest = seq[j]
        t = TILE[color]
        s.w = s.h = S
        s.r = 0.25*S
        s.art = (f'<rect x="{F(-S/2)}" y="{F(-S/2)}" width="{S}" height="{S}" rx="{F(s.r)}" fill="{t}"/>'
                 f'<g transform="scale({0.64*S/24:.3f}) translate(-12 -12)" fill="none" stroke="{GLYPH}" stroke-width="2.2" '
                 f'stroke-linecap="round" stroke-linejoin="round">{ICON[icon].format(c=GLYPH, t=t)}</g>')
        s.x = x + (hashf(ci, j, 1) - 0.5)*12
        s.rest = rest + (hashf(ci, j, 2) - 0.5)*20
        a = 4 + 18*hashf(ci, j, 3)
        s.ang = a if hashf(ci, j, 4) > 0.5 else -a
        s.seed = (ci, j)

    def outline(s, cx, cy, ang):
        """The rounded-square outline as a convex polygon."""
        hw, hh, r = s.w/2 - s.r, s.h/2 - s.r, s.r
        pts = []
        for (ox, oy), a0 in (((hw, hh), 0), ((-hw, hh), 90), ((-hw, -hh), 180), ((hw, -hh), 270)):
            for k in range(5):
                a = math.radians(a0 + 22.5*k)
                pts.append((ox + r*math.cos(a), oy + r*math.sin(a)))
        c, n = math.cos(math.radians(ang)), math.sin(math.radians(ang))
        return [(cx + px*c - py*n, cy + px*n + py*c) for px, py in pts]


def y_span(poly, x):
    ys = [y0 + (y1 - y0)*(x - x0)/(x1 - x0)
          for (x0, y0), (x1, y1) in zip(poly, poly[1:] + poly[:1]) if (x0 - x)*(x1 - x) <= 0 and x0 != x1]
    return (min(ys), max(ys)) if ys else None


def lowest_fit(A, B):
    """A is centred at y=0. Returns the largest centre y that keeps A above B, and the contact point."""
    lo = max(min(p[0] for p in A), min(p[0] for p in B))
    hi = min(max(p[0] for p in A), max(p[0] for p in B))
    best = None
    for i in range(121):
        x = lo + (hi - lo)*i/120
        a, b = y_span(A, x), y_span(B, x)
        if a and b and (best is None or b[0] - a[1] < best[0]): best = (b[0] - a[1], x, b[0])
    return best


def settle(u, D, v0, a=9.0, w=10.0):
    """Height above the rest line: D at impact, moving down at v0, damped to 0."""
    v0 = min(v0, 6*D)
    return D*math.exp(-a*u)*(math.cos(w*u) + (a - v0/D)/w*math.sin(w*u))


def draw(c, cx, cy, ang, s=0.0):
    return f'<g transform="translate({F(cx)} {F(cy)}) rotate({ang:.2f}) scale({1 + 0.5*s:.3f} {1 - s:.3f})">{c.art}</g>'


TILES = [[Tile(ci, j) for j in range(len(col[3]))] for ci, col in enumerate(COLS)]
# Per tile, against the tile before it at rest: centre y at contact, contact x, contact y, impact speed.
HIT = []
for cs in TILES:
    HIT.append([])
    for j, c in enumerate(cs):
        lower = cs[j - 1]
        yc, xc, yk = lowest_fit(c.outline(c.x, 0, c.ang), lower.outline(lower.x, lower.rest, lower.ang))
        HIT[-1].append((yc, xc, yk, math.sqrt(2*G*(yc - SPAWN))))


def hit_time(ci, k):
    hits = COLS[ci][1]
    return (hits[k % len(hits)] + N*(k//len(hits)))/FPS


def state(ci, k, T):
    """(tile, cx, cy, angle, squash, layer) for the k-th drop in column ci at time T, or None."""
    cs = TILES[ci]
    n = len(cs)
    c = cs[k % n]
    yc, xc, _, v_hit = HIT[ci][k % n]
    th, th_next = hit_time(ci, k), hit_time(ci, k + 1)
    if T < th - v_hit/G: return None
    if T < th:  # falling, turning slowly
        tau = th - T
        return c, c.x, yc - (v_hit*tau - 0.5*G*tau*tau), c.ang - 14*tau*(1 if c.ang > 0 else -1), 0, 1
    if T < th_next:  # caught mid-air, rocks and settles
        u = T - th
        torque = clamp((xc - c.x)/(c.w/2))
        rock = -6*torque*math.exp(-7*u)*math.sin(2*math.pi*1.8*u)
        s = 0.06*math.exp(-10*u)*math.cos(2*math.pi*3*u) if u < 0.5 else 0.0
        cy, ang = c.rest - settle(u, c.rest - yc, 0.42*v_hit), c.ang + rock
        prev = state(ci, k - 1, T) if u < 0.6 else None
        if prev:  # stays on top of the knocked tile until it drops clear
            fit = lowest_fit(c.outline(c.x, 0, ang), prev[0].outline(*prev[1:4]))
            if fit: cy = min(cy, fit[0] - 1)
        return c, c.x, cy, ang, s, 1
    u = T - th_next  # knocked out, spinning the way it was hit
    _, nxc, _, nv = HIT[ci][(k + 1) % n]
    cy = c.rest + 0.85*nv*u + 0.5*G*u*u
    if cy - (c.w + c.h)/2 > H: return None
    torque = clamp((nxc - c.x)/(c.w/2))
    spin = (60 + 90*hashf(*c.seed, 5))*(torque if abs(torque) > 0.25 else 0.25*c.out)*2
    vx = c.out*(10 + 30*hashf(*c.seed, 6))
    return c, c.x + vx*u, cy, c.ang + spin*u*min(1.0, u/0.25), 0, 0


def frame(f):
    T = f/FPS
    layers = ([], [])  # knocked tiles behind, the rest in front
    for ci, cs in enumerate(TILES):
        n = len(cs)
        base = (f//N)*n
        for k in range(base - n - 1, base + n + 2):
            st = state(ci, k, T)
            if st: layers[st[5]].append(draw(*st[:5]))
    return f'<rect width="{W}" height="{H}" fill="{BG}"/>' + "".join(layers[0]) + "".join(layers[1])


def title_svg():
    lg = open(LOGO).read()
    vb = re.search(r'viewBox="([^"]+)"', lg).group(1)
    body = re.sub(r'^<svg[^>]*>|</svg>\s*$', '', lg)
    S, fs, gap = 250, 60, 34
    top, bottom = S*2/93, S*91/93  # the cubes inside the logo's 93-unit viewBox
    y0 = (H - (bottom - top + gap + 0.88*fs))/2 - top  # centers the cubes and the name, descenders included
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}">'
            f'<svg x="{F((W - S)/2)}" y="{F(y0)}" width="{S}" height="{S}" viewBox="{vb}">{body}</svg>'
            f'<text x="{F(W/2)}" y="{F(y0 + bottom + gap + 0.76*fs)}" text-anchor="middle" font-family="DejaVu Sans" '
            f'font-weight="bold" font-size="{fs}" letter-spacing="-2.5" fill="{INK}">kaptain</text></svg>')


frames = os.path.join(OUT, "frames")
os.makedirs(frames, exist_ok=True)
for t in range(N):
    with open(os.path.join(frames, f"{t:04d}.svg"), "w") as f:
        f.write(f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}">{frame(t)}</svg>')
with open(os.path.join(OUT, "title.svg"), "w") as f:
    f.write(title_svg())
