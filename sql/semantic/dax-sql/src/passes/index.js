// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=319d11f';
import { ownRows } from './own-rows.js?v=319d11f';
import { fuse } from './fuse.js?v=319d11f';
import { joins } from './joins.js?v=319d11f';
import { standard } from './standard.js?v=319d11f';
import { outer } from './outer.js?v=319d11f';
import { exact } from './exact.js?v=319d11f';
import { share } from './share.js?v=319d11f';
import { inline } from './inline.js?v=319d11f';
import { renames } from './renames.js?v=319d11f';
import { prune } from './prune.js?v=319d11f';
import { pipe } from '../check.js?v=319d11f';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
