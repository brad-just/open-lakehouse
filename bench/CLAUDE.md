@../AGENTS.md
Results must validate against `schemas/bench-result.schema.json`. Don't vendor TPC query text (fetched at image build). When comparing runs, require identical profile, scale factor and worker count; call out differences.
