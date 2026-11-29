from graph_memory.ontology import (
    Action,
    Entity,
    InterfaceDef,
    ObjectTypeDef,
    Ontology,
    OntologyContext,
    Relation,
    build_context,
)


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


def test_object_type_def_validates() -> None:
    o = ObjectTypeDef(name="Plant", properties=("id", "name"), interfaces=("Named",))
    assert o.name == "Plant"
    try:
        ObjectTypeDef(name=" ", properties=())
    except ValueError:
        pass
    else:
        raise AssertionError("blank name accepted")
    try:
        ObjectTypeDef(name="X", properties=("a", "a"))
    except ValueError:
        pass
    else:
        raise AssertionError("duplicate props accepted")


def test_interface_def_validates() -> None:
    i = InterfaceDef(name="Named", properties=("name",))
    assert i.name == "Named"
    try:
        InterfaceDef(name=" ")
    except ValueError:
        pass
    else:
        raise AssertionError("blank name accepted")


def test_action_runs_and_audits() -> None:
    ont = Ontology()
    ont.register_interface(InterfaceDef(name="Named", properties=("name",)))
    ont.register_object(ObjectTypeDef(name="Plant", properties=("name",), interfaces=("Named",)))
    action = Action(
        name="rename",
        object_type="Plant",
        validate=lambda p: [] if p.get("name") else ["name required"],
        execute=lambda p: {"renamed": p["name"]},
    )
    ont.register_action(action)
    result = ont.invoke("rename", {"name": "NewPlant"}, actor="alice")
    assert result == {"renamed": "NewPlant"}
    log = ont.audit_log()
    assert len(log) == 1
    assert log[0].actor == "alice"
    assert log[0].action == "rename"


def test_action_validation_failure_no_audit() -> None:
    ont = Ontology()
    ont.register_object(ObjectTypeDef(name="Plant", properties=("name",)))
    action = Action(
        name="rename",
        object_type="Plant",
        validate=lambda p: ["name required"] if not p.get("name") else [],
    )
    ont.register_action(action)
    try:
        ont.invoke("rename", {})
    except ValueError:
        pass
    else:
        raise AssertionError("invalid params accepted")
    assert ont.audit_log() == []


def test_implements_interface() -> None:
    ont = Ontology()
    ont.register_interface(InterfaceDef(name="Named"))
    ont.register_object(ObjectTypeDef(name="Plant", interfaces=("Named",)))
    ont.register_object(ObjectTypeDef(name="Machine"))
    assert ont.implements("Plant", "Named") is True
    assert ont.implements("Machine", "Named") is False
    assert ont.objects_implementing("Named") == ["Plant"]


def test_register_unknown_object_type() -> None:
    ont = Ontology()
    try:
        ont.register_action(Action(name="a", object_type="Nope"))
    except ValueError:
        pass
    else:
        raise AssertionError("unknown object type accepted")


def test_invoke_unknown_action() -> None:
    ont = Ontology()
    try:
        ont.invoke("nope", {})
    except ValueError:
        pass
    else:
        raise AssertionError("unknown action accepted")
