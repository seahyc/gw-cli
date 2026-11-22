"""CLI for Google Tasks.

    gw tasks lists | list-create | list-rename | list-delete
    gw tasks list | get | create | update | complete | reopen | delete | move | clear
"""

from gw.auth import get_service
from gw.cli._common import run
from gw.services import tasks as svc

WRITE = ["https://www.googleapis.com/auth/tasks"]
READ = WRITE + ["https://www.googleapis.com/auth/tasks.readonly"]


def _cmd(scopes, fn):
    @run(scopes)
    def handler(args):
        return fn(get_service("tasks", scopes=scopes), args)
    return handler


def _list_arg(p):
    p.add_argument("--tasklist", default=svc.DEFAULT_LIST, help="Task list ID (default: your default list)")


def register(subparsers):
    parser = subparsers.add_parser("tasks", help="Google Tasks: task lists and tasks")
    sub = parser.add_subparsers(dest="tasks_command", required=True)

    sub.add_parser("lists", help="List task lists").set_defaults(func=_cmd(READ, lambda s, a: svc.list_tasklists(s)))
    p = sub.add_parser("list-create", help="Create a task list")
    p.add_argument("title")
    p.set_defaults(func=_cmd(WRITE, lambda s, a: svc.create_tasklist(s, a.title)))
    p = sub.add_parser("list-rename", help="Rename a task list")
    p.add_argument("tasklist")
    p.add_argument("title")
    p.set_defaults(func=_cmd(WRITE, lambda s, a: svc.rename_tasklist(s, a.tasklist, a.title)))
    p = sub.add_parser("list-delete", help="Delete a task list and its tasks")
    p.add_argument("tasklist")
    p.set_defaults(func=_cmd(WRITE, lambda s, a: svc.delete_tasklist(s, a.tasklist)))

    p = sub.add_parser("list", help="List tasks in a list")
    _list_arg(p)
    p.add_argument("--open", action="store_true", help="Leave out completed tasks")
    p.add_argument("--show-hidden", action="store_true", help="Include cleared completed tasks")
    p.add_argument("--due-min", help="RFC 3339 or YYYY-MM-DD")
    p.add_argument("--due-max", help="RFC 3339 or YYYY-MM-DD")
    p.add_argument("--updated-min", help="RFC 3339 or YYYY-MM-DD")
    p.add_argument("--max-results", type=int, default=100)
    p.add_argument("--raw", action="store_true")
    p.set_defaults(func=_cmd(READ, lambda s, a: svc.list_tasks(
        s, a.tasklist, not a.open, a.show_hidden, a.due_min, a.due_max, a.updated_min, a.max_results, a.raw)))

    p = sub.add_parser("get", help="Get one task")
    p.add_argument("task")
    _list_arg(p)
    p.set_defaults(func=_cmd(READ, lambda s, a: svc.get_task(s, a.task, a.tasklist)))

    p = sub.add_parser("create", help="Create a task")
    p.add_argument("title")
    _list_arg(p)
    p.add_argument("--notes")
    p.add_argument("--due", help="Due date (YYYY-MM-DD; Tasks stores the date only)")
    p.add_argument("--parent", help="Make it a subtask of this task")
    p.add_argument("--previous", help="Place it after this sibling task")
    p.set_defaults(func=_cmd(WRITE, lambda s, a: svc.create_task(s, a.title, a.tasklist, a.notes, a.due, a.parent, a.previous)))

    p = sub.add_parser("update", help="Change a task's title, notes, due date or status")
    p.add_argument("task")
    _list_arg(p)
    p.add_argument("--title")
    p.add_argument("--notes")
    p.add_argument("--due")
    p.add_argument("--status", choices=["needsAction", "completed"])
    p.set_defaults(func=_cmd(WRITE, lambda s, a: svc.update_task(s, a.task, a.tasklist, a.title, a.notes, a.due, a.status)))

    for name, status in (("complete", "completed"), ("reopen", "needsAction")):
        p = sub.add_parser(name, help=f"Mark a task {status}")
        p.add_argument("task")
        _list_arg(p)
        p.set_defaults(func=_cmd(WRITE, lambda s, a, status=status: svc.update_task(s, a.task, a.tasklist, status=status)))

    p = sub.add_parser("delete", help="Delete a task")
    p.add_argument("task")
    _list_arg(p)
    p.set_defaults(func=_cmd(WRITE, lambda s, a: svc.delete_task(s, a.task, a.tasklist)))

    p = sub.add_parser("move", help="Reorder, re-parent or move a task to another list")
    p.add_argument("task")
    _list_arg(p)
    p.add_argument("--parent", help="New parent task (omit for top level)")
    p.add_argument("--previous", help="Sibling to place it after (omit for first)")
    p.add_argument("--destination", help="Move to this task list")
    p.set_defaults(func=_cmd(WRITE, lambda s, a: svc.move_task(s, a.task, a.tasklist, a.parent, a.previous, a.destination)))

    p = sub.add_parser("clear", help="Hide all completed tasks in a list")
    _list_arg(p)
    p.set_defaults(func=_cmd(WRITE, lambda s, a: svc.clear_completed(s, a.tasklist)))
