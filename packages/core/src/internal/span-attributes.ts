/**
 * Internal: the `streamsy.*` span attribute keys. The names are public (release notes and
 * the projection reference list them). Values are ids and route params, never payloads.
 */

/** The stream a protocol operation acts on. */
export const StreamIdAttribute = "streamsy.stream.id";

/** The projection a pass runs. Every span inside the pass inherits it. */
export const ProjectionIdAttribute = "streamsy.projection.id";

/** The stream ids a pass reads, as a string array. */
export const ProjectionInputsAttribute = "streamsy.projection.inputs";

/** The projection generation of a pass. */
export const ProjectionGenerationAttribute = "streamsy.projection.generation";

/** The canonical JSON of a binding's encoded params. Set only for a binding with params. */
export const ProjectionParamsAttribute = "streamsy.projection.params";
