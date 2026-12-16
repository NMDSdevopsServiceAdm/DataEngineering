import copy

import pointblank as pb


def interrogate_stepwise(validation: pb.Validate) -> pb.Validate:
    """Interrogates a validation one step at a time to bound peak memory.

    A single `interrogate()` keeps the previous step's working tables alive while
    the next step runs, which exhausts memory on very large tables. Each step is
    interrogated on its own copy of the validation (the other steps inactive, so
    step numbers are unchanged) and only its result is kept. `tbl_checked` is not
    collected because it holds a table-sized copy per step.

    Args:
        validation (pb.Validate): The defined validation, not yet interrogated.

    Returns:
        pb.Validate: The same validation with every step interrogated, so reports
            and extracts are unchanged.
    """
    defined_steps = validation.validation_info
    interrogated_steps = []
    time_start = None
    time_end = None

    for step_index in range(len(defined_steps)):
        single_step_validation = copy.copy(validation)
        single_step_validation.validation_info = [
            copy.copy(step) for step in defined_steps
        ]
        for other_index, step in enumerate(single_step_validation.validation_info):
            step.active = step.active and other_index == step_index

        single_step_validation.interrogate(collect_tbl_checked=False)

        interrogated_steps.append(single_step_validation.validation_info[step_index])
        time_start = time_start or single_step_validation.time_start
        time_end = single_step_validation.time_end

    validation.validation_info = interrogated_steps
    validation.time_start = time_start
    validation.time_end = time_end
    return validation
