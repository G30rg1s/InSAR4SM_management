package InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries;

import jakarta.persistence.*;

import lombok.Getter;
import lombok.Setter;
import lombok.NoArgsConstructor;

import org.locationtech.jts.geom.MultiPolygon;

@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(
        name = "administrative_boundaries",
        uniqueConstraints = {
                @UniqueConstraint(
                        name = "uk_administrative_boundary_source",
                        columnNames = {
                                "source",
                                "source_id",
                                "country_code"
                        }
                )
        },
        indexes = {
                @Index(
                        name = "idx_admin_country",
                        columnList = "country_code"
                ),
                @Index(
                        name = "idx_admin_country_level",
                        columnList = "country_code, admin_level"
                ),
                @Index(
                        name = "idx_admin_parent",
                        columnList = "parent_id"
                )
        }
)
public class AdministrativeBoundaryEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(
            name = "source_id",
            nullable = false,
            length = 150
    )
    private String sourceId;

    @Column(
            name = "source",
            nullable = false,
            length = 50
    )
    private String source;

    @Column(
            name = "country_code",
            nullable = false,
            length = 2
    )
    private String countryCode;

    @Column(
            name = "name",
            nullable = false
    )
    private String name;

    @Column(name = "name_en")
    private String nameEnglish;

    @Column(
            name = "admin_level",
            nullable = false
    )
    private Integer adminLevel;

    @Column(
            name = "administrative_type",
            nullable = false,
            length = 100
    )
    private String administrativeType;

    @Column(name = "parent_id")
    private Long parentId;

    @Column(
            name = "municipality",
            nullable = false
    )
    private boolean municipality;

    @Column(
            name = "geometry",
            columnDefinition = "geometry(MultiPolygon,3035)",
            nullable = false
    )
    private MultiPolygon geometry;
}