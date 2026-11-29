from graph_memory.self_learning import SelfLearningOntology


def test_observe_creates_entity() -> None:
    ont = SelfLearningOntology()
    ont.observe("p1", "project", "Proj", "shipped v1")
    assert "p1" in ont._entities
    assert ont._entities["p1"].facts == ["shipped v1"]


def test_learn_infers_relations() -> None:
    ont = SelfLearningOntology()
    report = ont.learn(
        [
            ("p1", "project", "P1", "uses python"),
            ("p2", "project", "P2", "uses python"),
        ]
    )
    assert report.entity_count == 2
    assert report.new_relations == 1
    ctx = ont.context_for("p1")
    assert any(r.rel == "related_to" for r in ctx.relations)


def test_consolidate_dedups_facts() -> None:
    ont = SelfLearningOntology()
    ont.observe("p1", "project", "P1", "fact a")
    ont.observe("p1", "project", "P1", "fact b")
    # manually introduce a duplicate
    ont._entities["p1"].facts.append("fact a")
    removed = ont.consolidate()
    assert removed == 1
    assert ont._entities["p1"].facts == ["fact a", "fact b"]


def test_reflect_returns_summary() -> None:
    ont = SelfLearningOntology()
    ont.learn([("p1", "project", "P1", "fact a")])
    report = ont.reflect()
    assert report.entity_count == 1
    assert report.top_facts == [("fact a", 1)]


def test_context_for_filters_neighbors() -> None:
    ont = SelfLearningOntology()
    ont.learn(
        [
            ("a", "project", "A", "shared"),
            ("b", "tool", "B", "shared"),
            ("c", "concept", "C", "other"),
        ]
    )
    ctx = ont.context_for("a", depth=1)
    assert {e.key for e in ctx.entities} == {"a", "b"}


def test_invalid_entity_type() -> None:
    ont = SelfLearningOntology()
    try:
        ont.observe("x", "bogus", "X", "fact")
    except ValueError:
        pass
    else:
        raise AssertionError("unknown type accepted")


def test_learn_empty() -> None:
    ont = SelfLearningOntology()
    report = ont.learn([])
    assert report.entity_count == 0
    assert report.new_relations == 0
