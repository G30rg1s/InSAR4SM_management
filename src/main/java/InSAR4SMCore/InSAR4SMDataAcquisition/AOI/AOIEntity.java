package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.Setter;
import lombok.NoArgsConstructor;
import org.locationtech.jts.geom.Polygon;

@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "aois", uniqueConstraints = {@UniqueConstraint(columnNames = {"grid_row", "grid_column"})})
public class AOIEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, unique = true)
    private String code;

    @Column(
            nullable = false,
            columnDefinition = "geometry(Polygon,3035)"
    )
    private Polygon geometry;

    @Column(name = "grid_row", nullable = false)
    private Integer gridRow;

    @Column(name = "grid_column", nullable = false)
    private Integer gridColumn;

    @Column(nullable = false)
    private Double landPercentage;
}