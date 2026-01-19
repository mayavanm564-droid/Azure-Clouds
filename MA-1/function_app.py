import azure.functions as func
import logging
import math

app = func.FunctionApp()


@app.route(route="numericalintegral", auth_level=func.AuthLevel.ANONYMOUS)
def numericalintegral(req: func.HttpRequest) -> func.HttpResponse:
    logging.info('Processing request...')

    lower_param = req.params.get('lower')
    upper_param = req.params.get('upper')

    if not lower_param:
        lower = 0.0
    else:
        try:
            lower = float(lower_param)
        except ValueError:
            return func.HttpResponse("Lower must be a number", status_code=400)

    if not upper_param:
        upper = 3.14159
    else:
        try:
            upper = float(upper_param)
        except ValueError:
            return func.HttpResponse("Upper must be a number", status_code=400)

    # Calculation
    N = 1000000
    dx = (upper - lower) / N
    total = 0.0

    for i in range(N):
        x = lower + (i * dx)
        total += abs(math.sin(x)) * dx

    return func.HttpResponse(f"{total}", status_code=200)
