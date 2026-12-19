package InSAR4SMCore.InSAR4SMExecution.Jobs;

import java.util.List;
import InSAR4SMCore.InSAR4SMExecution.Jobs.InSAR4SMAOISchedulingService.Selection;

public final class InSAR4SMBatchReadinessService {
    private InSAR4SMBatchReadinessService() {}

    public static boolean canPreparePredictively(List<Selection> selections) {
        return !selections.isEmpty() && selections.stream().allMatch(selection ->
                !selection.seed() && selection.inputs() != null && selection.batch().isReady());
    }
}
