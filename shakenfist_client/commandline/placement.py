import json
import sys

import click
from prettytable import PrettyTable

from shakenfist_client import util
from shakenfist_client.apiclient import IncapableException


_field = util.field


@click.group(help='Placement query commands')
def placement():
    pass


def _parse_affinity(spec, param_hint='--affinity'):
    """Read one affinity document, or null for a shape which has none."""
    try:
        doc = json.loads(spec)
    except ValueError as e:
        raise click.BadParameter(
            'Affinity is not valid JSON: %s' % e, param_hint=param_hint)

    if doc is not None and not isinstance(doc, dict):
        raise click.BadParameter(
            'Affinity must be a JSON object, or null for a shape which has '
            'none', param_hint=param_hint)
    return doc


def _build_shapes(shape, affinity):
    """Combine the --shape and --affinity options into the API's shapes.

    The server takes an affinity document inside each shape, so the two
    options are paired by position. Pairing a shorter list against a longer
    one would silently attach an affinity to the wrong shape or drop one, so
    a count which differs is refused instead.
    """
    shapes = [util.parse_shape(s) for s in shape]
    if affinity:
        if len(affinity) != len(shapes):
            raise click.BadParameter(
                'Given %d --affinity for %d --shape: they pair by position, '
                'so give one --affinity per --shape, using null for a shape '
                'which has none' % (len(affinity), len(shapes)),
                param_hint='--affinity')

        for s, a in zip(shapes, affinity):
            doc = _parse_affinity(a)
            if doc is not None:
                s['affinity'] = doc
    return shapes


def _show_placement(ctx, answer):
    """Render a placement answer.

    Only fits is always present. A refusal adds stage and shape, and a
    cluster administrator's successful answer adds shapes, with the node
    each shape would land on and its ordered candidates. Every other caller
    is answered at set level, so shapes is rendered when it arrived and
    left out when it did not.
    """
    if ctx.obj['OUTPUT'] == 'json':
        print(json.dumps(answer, indent=4, sort_keys=True))
        return

    summary = [('fits', answer['fits'])]
    if not answer['fits']:
        summary.append(('stage', answer.get('stage')))
        summary.append(('shape', answer.get('shape')))

    shapes = answer.get('shapes')

    if ctx.obj['OUTPUT'] == 'pretty':
        x = PrettyTable()
        x.field_names = ['item', 'value']
        x.align = 'l'
        for k, v in summary:
            x.add_row([k, _field(v)])
        print(x)

        if shapes is not None:
            y = PrettyTable()
            y.field_names = ['shape', 'node', 'candidates']
            for index, s in enumerate(shapes):
                y.add_row([index, _field(s['node']),
                           _field(' '.join(s['candidates']))])
            print(y)

    elif ctx.obj['OUTPUT'] == 'simple':
        print('item,value')
        for k, v in summary:
            print('%s,%s' % (k, _field(v)))

        if shapes is not None:
            print('shape,node,candidates')
            for index, s in enumerate(shapes):
                print('%d,%s,%s' % (index, _field(s['node']),
                                    _field(' '.join(s['candidates']))))


@placement.command(name='check',
                   help="""
Ask whether a set of instance shapes would fit now.

The set is answered as a set: each shape is placed and charged to the node
it would land on before the next is considered, and the answer is all or
nothing. A set which does not fit is a successful query with fits false,
the pipeline stage which refused, and the index of the shape being walked.
That index counts shapes in request order after expansion, so a shape with
a count of three takes three consecutive indexes. Nothing is created,
reserved or held, and the room found may be gone by the next request.

A cluster administrator is also told which node each shape would land on
and the ordered candidates it was chosen from. Other callers are answered
for the set only.

Each --affinity belongs to the --shape in the same position, so give either
no --affinity or exactly one per --shape, using null for a shape which has
none. An affinity is a JSON object whose keys are the constraint names,
eg. --affinity '{"require_with_tag": ["database"]}'
""")
@click.option('--shape', 'shape', type=click.STRING, multiple=True,
              help=util.SHAPE_HELP)
@click.option('--affinity', 'affinity', type=click.STRING, multiple=True,
              help=('An affinity document as JSON for the --shape in the '
                    'same position, or null for a shape which has none. '
                    'May be given more than once'))
@click.pass_context
def placement_check(ctx, shape=None, affinity=None):
    if not shape:
        raise click.UsageError('Name at least one --shape to check.', ctx=ctx)

    shapes = _build_shapes(shape, affinity)
    try:
        answer = ctx.obj['CLIENT'].check_placement(shapes)
    except IncapableException as e:
        print(str(e))
        sys.exit(1)

    _show_placement(ctx, answer)
