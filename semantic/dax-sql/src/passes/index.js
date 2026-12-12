// The optimizer: passes over the query plan, each giving a plan that means the same, run for
// every engine.
import { decorrelate } from './decorrelate.js?v=ba13c54';
import { ownRows } from './own-rows.js?v=ba13c54';
import { fuse } from './fuse.js?v=ba13c54';
import { joins } from './joins.js?v=ba13c54';
import { standard } from './standard.js?v=ba13c54';
import { outer } from './outer.js?v=ba13c54';
import { exact } from './exact.js?v=ba13c54';
import { share } from './share.js?v=ba13c54';
import { inline } from './inline.js?v=ba13c54';
import { renames } from './renames.js?v=ba13c54';
import { prune } from './prune.js?v=ba13c54';
import { pipe } from '../check.js?v=ba13c54';

export const PASSES = [ownRows, decorrelate, fuse, joins, standard, outer, exact, share, inline, renames, prune];

export const optimize = pipe(PASSES.map(pass => [pass.name, pass]));
