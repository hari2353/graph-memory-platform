from graph_memory.ontology import Entity, OntologyContext, Relation, build_context


def test_entity_validates_type() -> None:
    e = Entity(key="p1", type="project", name="proj")
    assert e.key == "p1"
    try:
        Entity(key="x", type="bogus", name="x")
    except ValueError:
        pass
    else:
        raise AssertionError("unknown type accepted")


def test_relation_validates_type() -> None:
    r = Relation(src="a", rel="uses", dst="b")
    assert r.rel == "uses"
    try:
        Relation(src="a", rel="nope", dst="b")
    except ValueError:
        pass
    else:
        raise AssertionError("unknown rel accepted")


def test_build_context_depth_one_filters_neighbors() -> None:
    entities = [
        Entity(key="a", type="project", name="A"),
        Entity(key="b", type="tool", name="B"),
        Entity(key="c", type="concept", name="C"),
    ]
    relations = [Relation(src="a", rel="uses", dst="b")]
    ctx = build_context("a", entities, relations, facts=["shipped v1"], depth=1)
    assert {e.key for e in ctx.entities} == {"a", "b"}
    assert len(ctx.relations) == 1
    assert "shipped v1" in ctx.facts


def test_to_prompt_contains_sections() -> None:
    ctx = OntologyContext(
        focus="a", entities=[Entity(key="a", type="project", name="A")], relations=[], facts=["f1"]
    )
    text = ctx.to_prompt()
    assert "# Context for a" in text
    assert "## Entities" in text
    assert "## Recent facts" in text
    assert "f1" in text


def test_invalid_depth() -> None:
    try:
        build_context("a", [], [], depth=0)
    except ValueError:
        pass
    else:
        raise AssertionError("zero depth accepted")
