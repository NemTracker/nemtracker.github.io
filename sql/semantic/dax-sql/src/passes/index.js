// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=fe63ffe';
import { ownRows } from './own-rows.js?v=fe63ffe';
import { fuse } from './fuse.js?v=fe63ffe';
import { joins } from './joins.js?v=fe63ffe';
import { standard } from './standard.js?v=fe63ffe';
import { outer } from './outer.js?v=fe63ffe';
import { exact } from './exact.js?v=fe63ffe';
import { share } from './share.js?v=fe63ffe';
import { inline } from './inline.js?v=fe63ffe';
import { renames } from './renames.js?v=fe63ffe';
import { prune } from './prune.js?v=fe63ffe';
import { pipe } from '../check.js?v=fe63ffe';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
