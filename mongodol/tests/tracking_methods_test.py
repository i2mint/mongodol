"""Tracked calls keep the method's ``__name__`` whether a class or an instance is wrapped."""

from mongodol.tracking_methods import track_method_calls


def test_class_wrapping_records_a_named_function():
    @track_method_calls(tracked_methods="__getitem__")
    class D(dict):
        pass

    d = D(a=1)
    assert d["a"] == 1
    func, args, kwargs = d._tracks[0]
    assert func.__name__ == "__getitem__" and args == ("a",)


def test_instance_wrapping_records_a_named_function_that_still_runs():
    d = track_method_calls(dict(a=1), tracked_methods="__getitem__")
    assert d["a"] == 1
    func, args, kwargs = d._tracks[0]
    assert func.__name__ == "__getitem__"
    assert func(d, *args, **kwargs) == 1
