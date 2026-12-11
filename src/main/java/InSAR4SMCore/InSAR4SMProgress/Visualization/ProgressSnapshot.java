package InSAR4SMCore.InSAR4SMProgress.Visualization;

public record ProgressSnapshot(

        String key,
        String stage,
        String status,

        long processed,
        long total,
        String unit,

        Double percentage,
        double unitsPerSecond,

        long elapsedSeconds,
        Long estimatedRemainingSeconds,

        String message

) {}