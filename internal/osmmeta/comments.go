package osmmeta

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
)

// The comments on the metadata schema's tables, views, columns and join
// function: what readers see in psql's \d+ and in database tools. Kept here,
// next to the DDL, so they change with it; a PostGIS test checks that every
// table and column has one.

const (
	cOSMType  = `OSM element type: n node, w way, r relation ("char": cast with ::text for text)`
	cOSMID    = `OSM element id; with osm_type it identifies the element (nodes, ways and relations are numbered separately)`
	cChangeID = `Changeset of this version; NULL when the source has no changeset ids (extracts published without user metadata)`
)

// objectComments: table or view -> column ("" for the object itself) ->
// comment.
var objectComments = map[string]map[string]string{
	tMeta: {
		"": `Latest version of each OSM element the sync keeps (imposm-operator spec.metadata; which elements: position stream scope), one row per element. ` +
			`Join imposm's rows through element(osm_id, geometry).`,
		"osm_type":  cOSMType,
		"osm_id":    cOSMID,
		"version":   `Element version. For a deletion from a diff derived by comparing two extracts (regional extracts' diffs), the last version before it`,
		"timestamp": `When this version was made in OSM. For a deletion from a derived diff, the last version's (often years old): see deleted_at`,
		"changeset": cChangeID,
		"deleted":   `The element was deleted in OSM, or (derived diffs) left the extract's area`,
		"sequence":  `Replication sequence of the diff this row came from; 0: the snapshot`,
		"deleted_at": `Deleted rows: replication time of the diff that deleted the element, at most one replication period after the deletion. ` +
			`retention.deleted counts from it`,
	},
	tHistory: {
		"": `Every version of each element seen since the sync started (spec.metadata.history), append-only except for retention. ` +
			`Diffs derived by comparing two extracts (regional extracts' diffs) hold each element's state at the diff's end: versions made and replaced in between are not seen`,
		"osm_type":  cOSMType,
		"osm_id":    cOSMID,
		"version":   `Element version`,
		"timestamp": `When this version was made in OSM (a baseline's: its last edit, which may be years old)`,
		"changeset": cChangeID,
		"action": `baseline: the element at the snapshot (not an edit); create, modify, delete: from a diff. ` +
			`In derived diffs create also means the element entered the extract's area, with its existing version`,
		"sequence":    `Replication sequence of the diff this row came from; 0: the snapshot`,
		"recorded_at": `When the operator recorded the row`,
		"tags":        `history.mode full: the version's tags`,
		"lon":         `history.mode full: node longitude (WGS 84)`,
		"lat":         `history.mode full: node latitude (WGS 84)`,
		"nodes":       `history.mode full: way node ids in order`,
		"members":     `history.mode full: relation members, [{"type", "ref", "role"}, ...]`,
	},
	tSuperseded: {
		"": `When each version stopped being current: replaced by the next version, or deleted by a derived diff. ` +
			`The current version of an existing element has no row. Retention (maxAge, content) goes by it`,
		"osm_type":      cOSMType,
		"osm_id":        cOSMID,
		"version":       `The replaced version`,
		"superseded_at": `The next version's timestamp, or a derived deletion's diff time`,
	},
	tBreaks: {
		"":              `Holes in the history: each snapshot load onto a kept history (a source change, or history turned on again) starts new baselines`,
		"id":            `Row id`,
		"sequence_from": `The element metadata's replication sequence before the load (NULL: none)`,
		"sequence_to":   `The loaded snapshot's replication sequence`,
		"reason":        `Why the snapshot was loaded`,
		"at":            `When`,
	},
	tRetention: {
		"":             `Every retention pass that deleted or cleared rows, so pruned versions do not look as if they never existed`,
		"id":           `Row id`,
		"at":           `When`,
		"rule":         `maxAge, maxVersions, deleted, content or changesets (spec.metadata retention settings), or scope (elements outside a new scope)`,
		"cutoff":       `Rows replaced, deleted or closed before this were affected`,
		"rows_deleted": `Rows deleted`,
		"rows_cleared": `Rows whose content columns (tags, lon, lat, nodes, members) were cleared`,
	},
	tChangesets: {
		"":            `OSM changesets from the changeset replication, those within the sync's area (spec.metadata.changesets)`,
		"id":          `Changeset id`,
		"created_at":  `When the changeset was opened`,
		"closed_at":   `When it was closed (NULL while open)`,
		"open":        `Still open: it appears again, closed, in a later replication file`,
		"num_changes": `Number of changes in it`,
		"comment":     `Its comment tag (tags->>'comment')`,
		"tags":        `All its tags: comment, created_by, source, hashtags, ...`,
		"bbox":        `Its bounding box (EPSG:4326)`,
	},
	tPosition: {
		"": `Where each stream of the metadata is. Streams: owner (source: the sync using this schema), elements, ` +
			`history (the history's baselines came from this snapshot load), scope (which elements are kept: tagged, all, or mapped ` +
			`and a fingerprint of what the mapping matches), changesets, pruned, content, missing, bbox, prunedrows`,
		"stream":     `Stream name`,
		"sequence":   `Replication sequence reached (missing, prunedrows: a count)`,
		"timestamp":  `Data time reached`,
		"source":     `What the stream follows: snapshot and replication URLs, area, or owner`,
		"updated_at": `When the row last changed`,
	},
	vChanges: {
		"": `What each version in element_history changed against the previous kept version (history.mode full). ` +
			`Baselines and versions without a previous one are not listed`,
		"osm_type":         cOSMType,
		"osm_id":           cOSMID,
		"version":          `Element version`,
		"timestamp":        `When this version was made in OSM`,
		"changeset":        cChangeID,
		"action":           `create, modify or delete (see element_history.action)`,
		"sequence":         `Replication sequence of the diff it came from`,
		"previous_version": `The previous kept version it is compared with`,
		"tags_added":       `Tags new in this version: {key: value}`,
		"tags_removed":     `Tags gone in this version: {key: previous value}`,
		"tags_changed":     `Tags with a new value: {key: [old, new]}`,
		"moved_m":          `Nodes: metres moved`,
		"nodes_changed":    `Ways: the node list changed`,
		"members_changed":  `Relations: the member list changed`,
	},
}

// viewColumnComments: the columns a production table's view adds.
var viewColumnComments = map[string]string{
	"osm_version":   `Version of the row's OSM element (element_meta)`,
	"osm_timestamp": `When that version was made in OSM (element_meta)`,
	"osm_changeset": `Its changeset (element_meta); NULL when the source has no changeset ids`,
}

const elementComment = `Maps an imposm row (osm_id and geometry) to its OSM element (osm_type, osm_id), ` +
	`following the deployed mapping's use_single_id_space: join it to element_meta or element_history`

// syncComments writes the comments that are missing or differ, on the
// objects that exist: comments are kept as they are otherwise (COMMENT
// locks the object).
func (p *Postgres) syncComments(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, `
		SELECT c.relname, '', coalesce(obj_description(c.oid, 'pg_class'), '')
		FROM pg_class c WHERE c.relnamespace = $1::regnamespace AND c.relkind IN ('r', 'v')
		UNION ALL
		SELECT c.relname, a.attname, coalesce(col_description(c.oid, a.attnum), '')
		FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		WHERE c.relnamespace = $1::regnamespace AND c.relkind IN ('r', 'v')
		UNION ALL
		SELECT p.oid::regprocedure::text, '()', coalesce(obj_description(p.oid, 'pg_proc'), '')
		FROM pg_proc p WHERE p.pronamespace = $1::regnamespace AND p.proname = $2`, p.cfg.Schema, fElement)
	if err != nil {
		return err
	}
	type key struct{ rel, col string }
	have := map[key]string{}
	var funcs []string
	for rows.Next() {
		var k key
		var d string
		if err := rows.Scan(&k.rel, &k.col, &d); err != nil {
			return err
		}
		have[k] = d
		if k.col == "()" {
			funcs = append(funcs, k.rel)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	var stmts []string
	set := func(k key, want, stmt string) {
		if d, ok := have[k]; ok && d != want {
			stmts = append(stmts, stmt+` IS `+lit(want))
		}
	}
	for rel, cols := range objectComments {
		for col, want := range cols {
			if col == "" {
				kind := "TABLE"
				if rel == vChanges {
					kind = "VIEW"
				}
				set(key{rel, ""}, want, `COMMENT ON `+kind+` `+p.t(rel))
			} else {
				set(key{rel, col}, want, `COMMENT ON COLUMN `+p.t(rel)+`.`+quote(col))
			}
		}
	}
	// the views of production tables: this store's (their comment is the
	// marker, so only their columns)
	mine := viewMarker + p.cfg.Owner + " "
	for k, d := range have {
		if k.col == "" && strings.HasPrefix(d, mine) {
			for col, want := range viewColumnComments {
				set(key{k.rel, col}, want, `COMMENT ON COLUMN `+p.t(k.rel)+`.`+quote(col))
			}
		}
	}
	for _, f := range funcs {
		// regprocedure text is the qualified signature
		set(key{f, "()"}, elementComment, `COMMENT ON FUNCTION `+f)
	}
	return execAll(ctx, tx, stmts...)
}
