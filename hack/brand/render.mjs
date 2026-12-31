// Renders <dir>/frames/*.svg and <dir>/title.svg to PNG at the given width.
import fs from 'node:fs';
import path from 'node:path';
import { Resvg } from '@resvg/resvg-js';

const [, , dir, width] = process.argv;
const opts = { fitTo: { mode: 'width', value: Number(width) } };
const render = (src, dst) => fs.writeFileSync(dst, new Resvg(fs.readFileSync(src, 'utf8'), opts).render().asPng());
const frames = path.join(dir, 'frames');
for (const f of fs.readdirSync(frames).filter(f => f.endsWith('.svg')).sort())
  render(path.join(frames, f), path.join(frames, f.replace('.svg', '.png')));
render(path.join(dir, 'title.svg'), path.join(dir, 'title.png'));
