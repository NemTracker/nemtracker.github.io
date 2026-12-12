// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=60294fb';
import { ownRows } from './own-rows.js?v=60294fb';
import { fuse } from './fuse.js?v=60294fb';
import { joins } from './joins.js?v=60294fb';
import { standard } from './standard.js?v=60294fb';
import { outer } from './outer.js?v=60294fb';
import { exact } from './exact.js?v=60294fb';
import { share } from './share.js?v=60294fb';
import { inline } from './inline.js?v=60294fb';
import { renames } from './renames.js?v=60294fb';
import { prune } from './prune.js?v=60294fb';
import { pipe } from '../check.js?v=60294fb';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
